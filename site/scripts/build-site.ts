/**
 * Static site generator for wcol.dev.
 * Text-first server-rendered HTML with zero client JS except inside /playground/.
 * All benchmark tables and SVG charts are generated directly from docs/results/*.csv.
 *
 *   npm run build:site
 *   npm run build:site -- --playground     # also embeds dist/browser when present
 *   npm run build:site -- --base=/wcol/    # for a host that serves the site under a path
 */

import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { marked } from "marked";
import {
  type BenchRun,
  ciRatioProfileSvg,
  coreScalingSvg,
  type FeatureMatrix,
  featureMatrix,
  geomean,
  loadAllCiRuns,
  loadClickHouseLab,
  loadCloudflareAthena,
  loadDuckdbComparisons,
  memoryBudgetSvg,
  memorySweepFromComparisons,
  renderCiComparisonTable,
  scalingFromComparisons,
  wasmSizeData,
  wasmSizeSvg,
} from "./benchmarks.ts";
import {
  buildEngineeringCatalog,
  curatedEntries,
  engineeringDocsToRender,
  entriesByArea,
  essayAndExplainerEntries,
  homeHighlights,
} from "./engineering-diary.ts";
import { docPage, escapeHtml, page } from "./html.ts";

const SITE = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const ROOT = path.resolve(SITE, "..");
const DIST = path.join(SITE, "dist");
const withPlayground = process.argv.includes("--playground");
/** The path the site is served under, with its slashes: `/wcol/` at davidgtonge.github.io. */
const BASE = process.argv.find((arg) => arg.startsWith("--base="))?.slice("--base=".length) ?? "/";

marked.setOptions({ gfm: true, breaks: false });

function writeRoute(urlPath: string, html: string) {
  const dir = urlPath === "/" ? DIST : path.join(DIST, urlPath.replace(/^\//, "").replace(/\/$/, ""));
  fs.mkdirSync(dir, { recursive: true });
  const file = urlPath === "/" ? path.join(DIST, "index.html") : path.join(dir, "index.html");
  // Pages link from the site's root; the host's path goes in front here, once.
  fs.writeFileSync(file, html.replace(/\b(href|src)="\/(?!\/)/g, `$1="${BASE}`));
}

/** GitHub Pages served the explainers at its root before this site: keep those links working. */
function redirectOldExplainers() {
  for (const name of fs.readdirSync(path.join(DIST, "explainers"))) {
    if (!name.endsWith(".html") || name === "index.html") continue;
    const to = `explainers/${name}`;
    fs.writeFileSync(
      path.join(DIST, name),
      `<!DOCTYPE html>\n<meta charset="utf-8">\n<title>Moved</title>\n<meta http-equiv="refresh" content="0; url=${to}">\n<a href="${to}">This page has moved.</a>\n`,
    );
  }
}

function copyTree(src: string, dest: string, keep: (name: string) => boolean = () => true) {
  fs.mkdirSync(dest, { recursive: true });
  for (const name of fs.readdirSync(src)) {
    const from = path.join(src, name);
    const to = path.join(dest, name);
    const st = fs.statSync(from);
    if (st.isDirectory()) copyTree(from, to, keep);
    else if (keep(name)) fs.copyFileSync(from, to);
  }
}

const REPO_BLOB = "https://github.com/davidgtonge/wcol/blob/main/";

/** Where a markdown file's relative link goes on the site: a rendered page's route, a copied
 *  result under /results/, or else the file on GitHub. */
function siteLink(fromRel: string, href: string, routes: ReadonlyMap<string, string>): string {
  if (/^([a-z][a-z0-9+.-]*:|\/|#)/i.test(href)) return href;
  const [target = "", anchor] = href.split("#");
  const rel = path.posix.normalize(path.posix.join(path.posix.dirname(fromRel), target));
  const suffix = anchor ? `#${anchor}` : "";
  const route = routes.get(rel);
  if (route) return route + suffix;
  if (rel.startsWith("docs/results/")) return `/results/${rel.slice("docs/results/".length)}`;
  return REPO_BLOB + rel + suffix;
}

/** The ids GitHub gives a file's headings, so that its links to its own sections work here too. */
function withHeadingIds(html: string): string {
  const taken = new Map<string, number>();
  return html.replace(/<(h[2-6])>(.*?)<\/\1>/g, (_, tag: string, inner: string) => {
    const text = inner.replace(/<[^>]+>|&[a-z#0-9]+;/g, "").toLowerCase();
    const slug = text.replace(/[^\p{L}\p{N}\s_-]/gu, "").trim().replace(/\s/g, "-");
    const repeat = taken.get(slug) ?? 0;
    taken.set(slug, repeat + 1);
    return `<${tag} id="${repeat ? `${slug}-${repeat}` : slug}">${inner}</${tag}>`;
  });
}

function md(rel: string, routes: ReadonlyMap<string, string>): string {
  const full = path.join(ROOT, rel);
  const text = fs.readFileSync(full, "utf8");
  const stripped = text
    .replace(/^# .+\n+/, "")
    .replace(/^<!--\s*area:[^>]*-->\s*\n+/, "");
  const html = marked.parse(stripped) as string;
  return withHeadingIds(html)
    .replace(/(href|src)="([^"]*)"/g, (_, attr: string, href: string) => `${attr}="${siteLink(rel, href, routes)}"`)
    .replaceAll("<table>", '<div class="table-scroll"><table>')
    .replaceAll("</table>", "</table></div>");
}

function mdDoc(
  title: string,
  route: string,
  rel: string,
  parent: { href: string; label: string },
  routes: ReadonlyMap<string, string>,
): void {
  writeRoute(route, docPage(title, route, md(rel, routes), parent));
}

/** Production Rust lines, as `npm run loc` counts them. */
function productionLoc(): number {
  const out = execFileSync("npx", ["tsx", "scripts/loc.ts"], { cwd: ROOT, encoding: "utf8" });
  const total = out.match(/^total\s+([\d,]+)/m);
  if (!total) throw new Error(`no total in scripts/loc.ts output:\n${out}`);
  return Number(total[1]!.replaceAll(",", ""));
}

/** What a CI run's answers were: how many matched DuckDB, and which were timed only. */
function answerSummary(run: BenchRun): { matched: number; timedOnly: string[] } {
  return {
    matched: run.rows.filter((r) => r.answer === "match").length,
    timedOnly: run.rows.filter((r) => r.answer !== "match").map((r) => r.query),
  };
}

function ratioList(rows: BenchRun["rows"]): string {
  return rows.map((r) => `${r.query} (${r.ratio.toFixed(2)}×)`).join(", ");
}

/** The CI chart's caption: geomeans without the timed-only queries, and the largest leads and deficits. */
function ciRatioCaption(x: BenchRun, arm: BenchRun | null): string {
  const { timedOnly } = answerSummary(x);
  const without = (run: BenchRun) => geomean(run.rows.filter((r) => !timedOnly.includes(r.query)).map((r) => r.ratio));
  const byRatio = [...x.rows].sort((a, b) => a.ratio - b.ratio);
  const deficits = byRatio.filter((r) => r.ratio > 1).reverse();
  const withoutText = timedOnly.length
    ? ` Without ${timedOnly.join(", ")} (timed only), the geometric means are ${without(x).toFixed(2)}× on x86-64${arm ? ` and ${without(arm).toFixed(2)}× on arm64` : ""}.`
    : "";
  return `Per-query WCOL / DuckDB 2.0.1 ratios at <code>${x.commit}</code> (run <a href="https://github.com/davidgtonge/wcol/actions/runs/${x.run}">${x.run}</a>).${withoutText} Largest WCOL leads on x86-64: ${ratioList(byRatio.slice(0, 6))}. ${deficits.length ? ` Where DuckDB was faster: ${ratioList(deficits)}.` : ""}`;
}

type SiteData = {
  engineering: ReturnType<typeof buildEngineeringCatalog>;
  ci: ReturnType<typeof loadAllCiRuns>;
  scaling: ReturnType<typeof scalingFromComparisons>;
  memorySweep: ReturnType<typeof memorySweepFromComparisons>;
  clickhouse: ReturnType<typeof loadClickHouseLab>;
  cfCold: ReturnType<typeof loadCloudflareAthena>;
  cfHot: ReturnType<typeof loadCloudflareAthena>;
  wasmSizes: ReturnType<typeof wasmSizeData>;
  matrix: FeatureMatrix;
  loc: number;
  memorySvg: string;
  scalingSvg: string;
  ciRatioSvg: string;
  wasmSvg: string;
};

function homeBody(d: SiteData): string {
  const x = d.ci.latest.x86;
  const arm = d.ci.latest.arm;
  const recentNotes = engineeringListItems(homeHighlights(d.engineering), false);
  const answers = answerSummary(x);
  const chX86 = d.clickhouse.find((r) => r.arch === "x86-64");
  const chArm = d.clickhouse.find((r) => r.arch === "arm64");
  const node = d.wasmSizes.find((e) => e.label === "wcol_node.wasm")!;
  const payloadGz = d.wasmSizes.reduce((t, e) => t + e.gzipBytes, 0);

  return `
<h1>WCOL</h1>
<p class="lead">A columnar SQL engine for Parquet files, written in Rust.</p>
<p>You give WCOL a memory budget. It spills to stay inside it, and refuses a query that can't. One Rust planner and execution core runs natively on every core of a machine, in a browser's Web Worker, and across Cloudflare Durable Objects and Containers. The operators are not rewritten for each host.</p>
<p class="links-row"><a href="https://github.com/davidgtonge/wcol">GitHub</a> · <a href="/docs/">Documentation</a> · <a href="/playground/">Browser demo</a> · <a href="/benchmarks/">Benchmarks</a></p>

<hr>

<h2>Architecture</h2>
<p>A query is compiled once into a physical graph of streaming tasks with four explicit roles:</p>
<dl class="roles">
  <dt>Coordinator</dt>
  <dd>Reads Parquet footers, plans the SQL into a physical task graph, assigns row-group work claims dynamically at runtime, enforces attempt leases, and hosts the finaliser.</dd>
  <dt>Scanner</dt>
  <dd>Decodes Parquet pages into a fixed, compacting page arena, evaluates predicates into packed bitmasks, computes expressions, and emits either rows or locally combined partial aggregates.</dd>
  <dt>Reducer</dt>
  <dd>Receives hash-partitioned partial aggregate streams, merges group states in widening columnar tables, ranks top-k groups early, and spills 16-way hash partitions when memory hits its ceiling.</dd>
  <dt>Finaliser</dt>
  <dd>Merges final states from scanners or reducers, evaluates post-aggregate expressions, window functions, <code>ORDER BY</code> and <code>LIMIT</code>, and encodes JSON or Parquet output.</dd>
</dl>

<figure class="figure">
  <img src="/assets/architecture.svg" alt="WCOL execution roles and data flow: Coordinator control plane over parallel Scanners, hash exchange, partitioned Reducers with 16-way spill, and Finaliser" width="820" height="400">
  <figcaption>Hash-partitioned execution graph. Metadata-only, gather, unordered Parquet export, and range-sorted export use subsets of the same task roles.</figcaption>
</figure>

<div class="table-scroll">
<table class="data-table">
<thead>
  <tr><th></th><th>Native</th><th>Browser</th><th>Distributed (Cloudflare)</th></tr>
</thead>
<tbody>
  <tr><td>Execution units</td><td>OS threads, or processes</td><td>One Web Worker</td><td>Durable Objects + Containers</td></tr>
  <tr><td>Data transfer</td><td>Buffers moved between threads</td><td>Bounded pipes inside the worker</td><td>Streaming RPC (64 KiB WCS)</td></tr>
  <tr><td>Storage</td><td>Local files</td><td>Local File / HTTP Range</td><td>R2 object storage</td></tr>
  <tr><td>Spill</td><td>Temporary local files</td><td>Refused pre-open if over budget</td><td>R2 sorted/partitioned runs or container NVMe</td></tr>
  <tr><td>Execution core</td><td>Rust (native)</td><td>Rust / Wasm</td><td>Rust / Wasm (+ native container reducer)</td></tr>
</tbody>
</table>
</div>

<h3>Why these choices matter</h3>
<ul>
  <li><strong>Sans-I/O state machines separate computation from transport.</strong> Every task is a <code>StreamPoolSession</code> driven by a <code>step()</code> loop that does no I/O. The host only supplies bytes and drains ports, so the same graph runs on one thread in a fixed order for testing, across native CPU cores, or across Durable Objects (as configured, up to 32 scans and 128 reducers).</li>
  <li><strong>Zero-copy locally, bounded streams remotely.</strong> Native edges move ownership of double-buffered <code>Vec</code> frames between threads without serialising. Distributed edges stream fixed-cap 64 KiB WCS frames with at most one pending read and one ready chunk per port, propagating backpressure from a slow reducer all the way back to R2 range requests.</li>
  <li><strong>Memory is accounted for before work begins.</strong> Before any task opens, the host reserves every task's minimum floor; graphs exceeding the budget fail immediately instead of crashing mid-query. Additional memory is granted from a shared pool or refused, triggering 16-way hash-partitioned spill whose in-memory blocks share the exact format of disk and R2 spill blocks.</li>
  <li><strong>Columnar kernels avoid materialisation.</strong> Parquet pages decompress directly into a single compacting arena and lend borrowed views to filters and combiners. Dictionary-encoded strings remain integer IDs through predicates and partial aggregation; wide top-k queries defer reading output-only columns to a second pass over only the winning row IDs.</li>
</ul>
<p class="small"><a href="/architecture/">Read the full architecture breakdown →</a></p>

<hr>

<h2>Performance</h2>
<p>On GitHub CI's 4-vCPU runners over the full 100M-row ClickBench <code>hits.parquet</code> file (14.8&nbsp;GB), across all ${x.rows.length} queries WCOL took ${x.geoMean.toFixed(2)}× DuckDB's time on x86-64 (${escapeHtml(x.cpu)})${arm ? ` and ${arm.geoMean.toFixed(2)}× on arm64 (${escapeHtml(arm.cpu)})` : ""}, by geometric mean. These are the project's own runs of ClickBench's queries and data, not results ClickBench has published.</p>

<p class="meta">Established CI · warm metadata on both engines · 4 threads, 12 GiB · commit <code>${x.commit}</code> · run <a href="https://github.com/davidgtonge/wcol/actions/runs/${x.run}">${x.run}</a></p>
<div class="table-scroll">
<table class="bench-table">
<thead>
  <tr><th>Runner</th><th>CPU</th><th class="num">WCOL</th><th class="num">DuckDB 2.0.1</th><th class="num">Geomean (43 Q)</th><th class="num">Excl. Q0, Q6</th><th class="num">WCOL faster</th></tr>
</thead>
<tbody>
  <tr>
    <td>x86-64</td>
    <td>${escapeHtml(x.cpu)}</td>
    <td class="num">${x.wcolTotal.toFixed(1)} s</td>
    <td class="num">${x.duckTotal.toFixed(1)} s</td>
    <td class="num win">${x.geoMean.toFixed(3)}×</td>
    <td class="num">${x.geoMeanNoMeta.toFixed(3)}×</td>
    <td class="num">${x.wcolFaster} / ${x.rows.length}</td>
  </tr>
  ${
    arm
      ? `<tr>
    <td>arm64</td>
    <td>${escapeHtml(arm.cpu)}</td>
    <td class="num">${arm.wcolTotal.toFixed(1)} s</td>
    <td class="num">${arm.duckTotal.toFixed(1)} s</td>
    <td class="num win">${arm.geoMean.toFixed(3)}×</td>
    <td class="num">${arm.geoMeanNoMeta.toFixed(3)}×</td>
    <td class="num">${arm.wcolFaster} / ${arm.rows.length}</td>
  </tr>`
      : ""
  }
</tbody>
</table>
</div>
<p class="small muted">Ratios below 1.0× mean WCOL was faster (10&nbsp;ms is added to both times, as ClickBench does). GitHub's runners change CPU from run to run, so compare the two engines within a row, not rows with each other. ${answers.matched} of ${x.rows.length} answers matched DuckDB; ${answers.timedOnly.join(", ")} (unordered <code>LIMIT 10</code>, which many answers satisfy) was timed only. In a separate 1&nbsp;GiB CI run on branch <code>bench-memory</code> at <code>8c1dd40</code> (<a href="https://github.com/davidgtonge/wcol/actions/runs/50595273163">50595273163</a>), both engines completed all 43 queries; WCOL took <code>0.644×</code> DuckDB's time on x86-64 and <code>0.647×</code> on arm64. WCOL refused 6 of the 43 at 0.5&nbsp;GiB in the same run, and 28 at 0.25&nbsp;GiB, before starting them: their tasks need more than that. That is why GitHub marks the run as failed.</p>

<figure class="figure">
  ${d.memorySvg}
  <figcaption>Memory-limit efficiency (preliminary GCP lab run, DuckDB 1.3.2). Because spilling is partitioned by hash and built into the reducer model, cutting memory from 8&nbsp;GiB to 2&nbsp;GiB adds only 0.2&nbsp;s to WCOL's 29-query total while DuckDB degrades 3.76× and OOMs on Q33.</figcaption>
</figure>

<figure class="figure">
  ${d.scalingSvg}
  <figcaption>Core-count scaling from 2 to 16 cores (preliminary GCP lab run, 8&nbsp;GiB budget, DuckDB 1.3.2). From 2 to 16 cores, WCOL's 33-query total drops 5.8× (70.0&nbsp;s → 12.1&nbsp;s) vs 6.7× for DuckDB (57.7&nbsp;s → 8.7&nbsp;s).</figcaption>
</figure>

<ul>
  <li><strong>ClickHouse:</strong> In a one-off hot lab run against ClickHouse 27.1 (commit <code>${chX86?.commit ?? ""}</code>), ClickHouse was faster: WCOL took ${chX86?.wcolVsChGeo.toFixed(2)}× ClickHouse's time on x86-64 and ${chArm?.wcolVsChGeo.toFixed(2)}× on arm64 (geometric mean).</li>
  <li><strong>Distributed serverless (Cloudflare):</strong> Across 37 ClickBench queries on 100M rows in R2 against Amazon Athena's hot times (older deploy <code>${d.cfCold.commit}</code>), WCOL averaged <code>${d.cfCold.geoMean.toFixed(2)}×</code> Athena cold (fresh DOs &amp; containers, zero idle cost) and <code>${d.cfHot.geoMean.toFixed(2)}×</code> with a warm pool.</li>
  <li><strong>Wasm footprint:</strong> At <code>${node.commit}</code>, CI built the default node Wasm (Snappy) at ${(node.gzipBytes / 1000).toFixed(0)}&nbsp;KB gzipped (${(node.rawBytes / 1_000_000).toFixed(2)}&nbsp;MB raw); gzip and zstd page decoders are opt-in builds. The browser loads node and coordinator Wasm: ${(payloadGz / 1_000_000).toFixed(2)}&nbsp;MB gzipped.</li>
</ul>
<p class="small"><a href="/benchmarks/">Full 43-query tables, methodology, ClickHouse &amp; Cloudflare runs, and raw CSVs →</a></p>

<hr>

<h2>Try WCOL</h2>
<p>The <a href="/playground/">browser playground</a> loads the same coordinator and node Wasm modules that run on Cloudflare inside a local Web Worker. Run SQL against the 500,000-row ClickBench sample or drop in any local Parquet file; nothing leaves your browser, and wall time, planning time, execution time, bytes read, and peak Wasm memory are reported per query.</p>

<hr>

<h2>Project status</h2>
<p>WCOL is open-source research software under active development, not a drop-in warehouse replacement.</p>
<ul>
  <li><strong>Implemented SQL:</strong> <code>SELECT</code> over one source table (one or multiple Parquet files with identical schema); predicates, arithmetic, string functions, <code>LIKE</code>, regex (<code>REGEXP_REPLACE</code> / <code>WHERE</code>), <code>CASE WHEN</code>; <code>GROUP BY</code>, <code>HAVING</code>, <code>COUNT(DISTINCT)</code>, <code>APPROX_COUNT_DISTINCT</code> (HLL); <code>ORDER BY</code>, <code>LIMIT</code>/<code>OFFSET</code>; CTEs (<code>WITH</code>) and non-correlated subqueries (<code>IN</code>, scalar); window functions (<code>ROW_NUMBER</code>, <code>RANK</code>, <code>DENSE_RANK</code>, <code>COUNT</code>/<code>SUM</code>/<code>AVG OVER</code> with running and sliding <code>ROWS</code> frames, <code>LAG</code>/<code>LEAD</code> of a number); JSON and Hive-partitioned Parquet output; optional <code>CREATE MODEL</code> k-means. In CI, ${answers.matched} of the ${x.rows.length} ClickBench answers match DuckDB's; ${answers.timedOnly.join(", ")} is timed only. Of ${d.matrix.queries} randomized ClickBench-style queries in the feature matrix (<code>cargo test -p wcol --features native,kmeans --test feature_matrix</code>), WCOL answers ${d.matrix.answered} at <code>${d.matrix.commit}</code>, all as DuckDB does, and refuses the rest (<a href="https://github.com/davidgtonge/wcol/actions/runs/${d.matrix.run}">CI run</a>).</li>
  <li><strong>Supported formats &amp; hosts:</strong> Parquet (flat columns: booleans, integers, floats, strings/JSON/ENUM, <code>DATE</code>, <code>TIME</code>, <code>TIMESTAMP</code>, <code>DECIMAL</code> up to 18 digits, <code>UUID</code>; Uncompressed, Snappy, optional GZIP and ZSTD). Native Linux/macOS (x86-64-v3 &amp; arm64), Browser WebAssembly, and Cloudflare Workers / Durable Objects / Containers.</li>
  <li><strong>Current limitations:</strong> A query reads one table. General joins are not supported: a <code>JOIN</code>, <code>INTERSECT</code>, <code>EXCEPT</code> or <code>EXISTS</code> runs only where the planner can rewrite it as one pass over that table's groups. There is no <code>UNION</code>, <code>WITH RECURSIVE</code> or nested column, and no <code>MIN</code>/<code>MAX OVER</code> or <code>LAG</code>/<code>LEAD</code> of text. Queries WCOL can't run are refused with an error that says why.</li>
  <li><strong>Planned (not implemented):</strong> General hash joins (a join task is in the code, but no query uses it yet), broader SQL coverage, and a new Cloudflare benchmark: the one above ran an older build.</li>
</ul>

<hr>

<h2>Engineering notes</h2>
<p>Design records, benchmark post-mortems, and failed optimisations are published directly from the repository.</p>
<ul class="engineering-list">
${recentNotes}
</ul>
<p class="small"><a href="/engineering/">All engineering notes and interactive explainers →</a></p>
`;
}

function architectureBody(loc: number): string {
  return `
<h1>Execution Architecture</h1>
<p class="lead">One sans-I/O Rust core composed into four explicit roles, mapped onto native threads, a browser's Web Worker, or Cloudflare Durable Objects.</p>

<figure class="figure">
  <img src="/assets/architecture.svg" alt="WCOL execution roles and data flow" width="820" height="400">
  <figcaption>Fig. 1 — Control plane (planning, work claims, attempt leases) and data plane (scans, hash exchange, partitioned reducers, finaliser).</figcaption>
</figure>

<h2>1. Physical planning shapes</h2>
<p><code>wcol-plan</code> reads the Parquet footer via a zero-allocation Thrift Compact Protocol walker (<a href="https://crates.io/crates/compact-parquet-thrift"><code>compact-parquet-thrift</code></a>), prunes row groups using column chunk statistics, and lowers the query into one of these physical shapes:</p>
<ul>
  <li><strong>Metadata only:</strong> <code>COUNT(*)</code> or integer <code>MIN</code>/<code>MAX</code> when every row group carries statistics. Answered straight from the footer with zero data reads (ClickBench's Q0 and Q6 take about 1&nbsp;ms in CI).</li>
  <li><strong>Gather:</strong> Scans aggregate locally and stream partial states straight to the finaliser when estimated group state fits in one node.</li>
  <li><strong>Hash:</strong> Scans partition partial aggregates by 64-bit group key hash across a power-of-two reducer count. Reducers merge, optionally rank top-k groups, and feed the finaliser.</li>
  <li><strong>Rows (and two-pass late materialisation):</strong> Scans filter and apply local top-k or limits before forwarding row frames to the coordinator root, which performs final sorting and window functions. For wide top-k queries (e.g. Q23 returning all 105 columns), pass 1 scans only filter and sort keys to find winning row IDs; pass 2 fetches output-only columns solely for those winning rows.</li>
  <li><strong>Hash windows (native only):</strong> When a query's window functions all partition by the same columns, scans send each row to a window task by the hash of those columns, and one root then sorts and limits. On other hosts the root computes the windows.</li>
  <li><strong>Parts &amp; Range sort:</strong> Unordered Parquet exports write one file per scan task (optionally Hive-partitioned by column values). Sorted multi-node Parquet exports sample composite sort keys from footers, range-partition rows across workers, sort per range, and publish an atomic manifest.</li>
</ul>

<h2>2. Dynamic work claims</h2>
<p>Parquet row groups are rarely uniform in compressed size or predicate selectivity, and remote workers do not run at identical CPU speeds. Instead of statically assigning row groups to scanners up front, the planner orders work units heaviest-first into per-scan queues, and scanners claim row groups at runtime—pulling from the fullest queue in their group. Heavy row groups start immediately on whichever scanner has capacity, and stragglers finish on the lightest remaining units. For row top-k queries, queues are ordered by best footer sort-key bound so early results tighten the threshold and allow later row groups to be skipped completely unread.</p>

<h2>3. Inside a sans-I/O task</h2>
<figure class="figure">
  <img src="/assets/task-session.svg" alt="Inside a StreamPoolSession: imperative host shell, sans-I/O step loop, double-buffered ports, compacting page arena, kernels, widening group table, and memory budget" width="820" height="316">
  <figcaption>Fig. 2 — Boundary between the imperative host and the sans-I/O <code>StreamPoolSession</code>. A test with a counting allocator checks that decoding pages allocates nothing.</figcaption>
</figure>
<p>Every task is a <code>StreamPoolSession</code> in <code>wcol-exec</code>. The host calls <code>step(max_work)</code> in a run-until-blocked loop and services the returned actions (storage reads, port transfers, spill puts/gets).</p>
<ul>
  <li><strong>One compacting page arena per scan:</strong> Rather than allocating a worst-case buffer per column, <code>wcol-parquet</code> allocates one arena sized from the footer. Live decompressed pages live at offsets inside that arena; when space runs low, live pages compact to the front in place and column decoders update only their base offset. A page that cannot fit fails with an explicit error naming column, row group, and sizes.</li>
  <li><strong>Borrowed column views and dictionary preservation:</strong> Decoded batches are lent directly from the scanner's arena as canonical <code>Batch&lt;'a&gt;</code> slices until the next <code>step()</code>. Dictionary-encoded string columns stay as integer IDs through predicate evaluation (including regex predicates, which test each dictionary entry once) and partial aggregation.</li>
  <li><strong>Double-buffered ports and backpressure:</strong> Each task supports up to 128 input and 128 output ports, each with two slots. On native threads, edges move <code>Vec</code> buffer ownership between tasks with zero copies or serialisation. Over Cloudflare Durable Object RPC, edges stream WCS1 frames capped at 64&nbsp;KiB; fan-in is pulled per edge with at most one pending read and one ready frame per port, so slow consumers throttle upstream R2 reads directly.</li>
</ul>

<h2>4. Explicit memory accounting and 16-way hash spill</h2>
<p>Memory pressure is treated as a first-class execution path rather than an emergency fallback:</p>
<ol>
  <li><strong>Floors reserved up front:</strong> Every task declares its exact minimum working memory (opening hash table, spill block, merge buffers, page arena). <code>check_budget</code> reserves the sum of all floors before any task opens; if the sum exceeds the host budget, the query is refused immediately without allocating.</li>
  <li><strong>Whole grants from a shared pool:</strong> When a reducer's active table fills, it requests a growth grant from the remaining budget. A grant succeeds whole or is refused immediately.</li>
  <li><strong>Widening columnar group tables:</strong> Group aggregate columns start narrow (<code>u8</code> counts) and widen whole-column (<code>u8 → u16 → u32 → u64</code>) only when a value overflows, which keeps per-group memory small.</li>
  <li><strong>16-way radix hash spill (no sort-merge):</strong> When a growth is refused, WCOL partitions the active table into 16 hash buckets by 4 bits of the stored 64-bit key hash—never sorting by key. Blocks stay in RAM while the host grants block memory, and overflow to temporary files or R2 using the exact same block format. Once inputs finish, each partition is rebuilt one at a time in the emptied table (recursing on the next 4 hash bits if a skewed partition still overflows). Replacing sorted multiway merge with hash-partitioned spill improved cache locality and deleted the spill sort and merge heap.</li>
</ol>

<h2>5. Distributed reliability on Cloudflare</h2>
<ul>
  <li><strong>Split Wasm binaries:</strong> <code>wcol-node-wasm</code> excludes the SQL planner (enforced by CI export checks); <code>wcol-coordinator-wasm</code> excludes the Parquet scanner, so each stays small.</li>
  <li><strong>Durable Object + Container tiering:</strong> With <code>"reducers": "auto"</code>, the coordinator compares estimated group state against Durable Object capacity (128 DOs × 16&nbsp;MiB target). Larger group states automatically route to Cloudflare Containers running <code>wcol-reducer-server</code>—the exact same native Rust reducer over HTTP with instance RAM and local-disk spill.</li>
  <li><strong>Attempt fencing and recovery:</strong> Each job attempt claims a lease in coordinator SQLite and addresses fresh node DOs by <code>graph:{job}:a{attempt}:s{slot}</code>. Every error carries a typed <code>ErrorClass</code> (<code>refused</code>, <code>bad_input</code>, <code>retryable</code>, <code>bug</code>). Only <code>retryable</code> infrastructure errors trigger a new attempt (up to 3); superseded attempts cannot commit. Parquet outputs stage manifests before atomic pointer publication.</li>
  <li><strong>Scale to zero:</strong> Coordinators and nodes clear alarms on completion and hibernate (&lt;200&nbsp;ms wake); containers are destroyed immediately after output is read. Nothing runs between jobs.</li>
</ul>

<h2>6. Crate layout (${loc.toLocaleString("en-GB")} production lines)</h2>
<p>Dependencies are strictly acyclic and one-way; the scanner and reducer crates deny <code>unsafe</code> code outside a few marked exceptions (such as the zstd decoder's C bindings), and the predicate crate forbids it. Line counts are production Rust as <code>npm run loc</code> counts them.</p>
<pre><code>wcol-data        ─  canonical WcolBatch / WcolColumn, dictionaries, selection mask, WCS1 frames
wcol-predicate   →  wcol-data (predicate IR, compilation, SIMD filter kernels)
wcol-aggregate   →  wcol-data (WCS1 header only; group table, widening aggs, HLL, 16-way spill)
wcol-parquet     →  wcol-data, wcol-predicate (sans-I/O scanner, page arena, Parquet writer)
wcol-exec        →  wcol-data, wcol-predicate, wcol-parquet, wcol-aggregate (StreamPoolSession, tasks, FFI)
wcol-plan        →  wcol-exec + leaf crates (SQL parser, logical &amp; physical planner, job graph)
wcol             →  native multi-threaded host (run_native), CLI (native_run), bench binaries
wcol-node-wasm / wcol-coordinator-wasm / wcol-reducer-server  →  thin host entry points</code></pre>
<p class="small muted">Source docs: <a href="/docs/architecture-repo/">docs/architecture.md</a> · <a href="/engineering/unified-sans-io-host/">unified-sans-io-host</a> · <a href="/docs/native-host/">docs/native-host.md</a> · <a href="/engineering/partitioned-spill/">partitioned-spill</a> · <a href="/explainers/">Interactive explainers</a>.</p>
`;
}

function benchmarksBody(d: SiteData): string {
  const x = d.ci.latest.x86;
  const arm = d.ci.latest.arm;
  const historyRows = d.ci.history
    .map(
      (r) => `<tr>
    <td>${r.date}</td>
    <td>${r.arch}</td>
    <td>${escapeHtml(r.cpu)}</td>
    <td class="mono">${r.commit}</td>
    <td class="num">${r.wcolTotal.toFixed(1)} s</td>
    <td class="num">${r.duckTotal.toFixed(1)} s</td>
    <td class="num ${r.geoMean < 1 ? "win" : "loss"}">${r.geoMean.toFixed(3)}×</td>
    <td class="num">${r.wcolFaster} / ${r.rows.length}</td>
    <td><a href="/results/${r.file}">CSV</a></td>
  </tr>`,
    )
    .join("\n");

  const memRows = d.memorySweep.points
    .map((p) => {
      const ratio = p.wcol / p.duck;
      return `<tr>
    <td class="num">${p.budgetGib} GiB</td>
    <td class="num">${p.wcol.toFixed(2)} s</td>
    <td class="num">${p.duck.toFixed(2)} s</td>
    <td class="num ${ratio < 1 ? "win" : "loss"}">${ratio.toFixed(2)}×</td>
  </tr>`;
    })
    .join("\n");

  const scaleBase = d.scaling[0]!;
  const scaleRows = d.scaling
    .map((p) => {
      const wSpd = scaleBase.wcol / p.wcol;
      const dSpd = scaleBase.duck / p.duck;
      return `<tr>
    <td class="num">${p.threads}</td>
    <td class="num">${p.wcol.toFixed(1)} s</td>
    <td class="num">${wSpd.toFixed(2)}×</td>
    <td class="num">${p.duck.toFixed(1)} s</td>
    <td class="num">${dSpd.toFixed(2)}×</td>
    <td class="num">${(p.wcol / p.duck).toFixed(2)}×</td>
  </tr>`;
    })
    .join("\n");

  const chRows = d.clickhouse
    .map(
      (r) => `<tr>
    <td>${r.arch}</td>
    <td>${escapeHtml(r.cpu)}</td>
    <td class="num">${r.clickhouseTotal.toFixed(1)} s</td>
    <td class="num">${r.wcolTotal.toFixed(1)} s</td>
    <td class="num">${r.duckTotal.toFixed(1)} s</td>
    <td class="num loss">${r.wcolVsChGeo.toFixed(2)}×</td>
    <td class="num">${r.duckVsChGeo.toFixed(2)}×</td>
    <td class="num">${r.wcolFasterThanCh} / ${r.count}</td>
  </tr>`,
    )
    .join("\n");

  const wasmRows = d.wasmSizes
    .map(
      (e) => `<tr>
    <td>${escapeHtml(e.label)}</td>
    <td class="num">${e.rawBytes.toLocaleString()}</td>
    <td class="num">${e.gzipBytes.toLocaleString()}</td>
    <td class="num">${e.gzipBudget ? e.gzipBudget.toLocaleString() : "—"}</td>
  </tr>`,
    )
    .join("\n");

  return `
<h1>Benchmarks</h1>
<p class="lead">Every chart and table on this page is generated at build time from committed CI and lab CSV artifacts under <code>docs/results/</code>. Ratios under <code>1.00×</code> mean WCOL took less time.</p>
<p class="small muted">Dataset for all full-scale runs: ClickBench <code>hits.parquet</code> (99,997,497 rows, 105 columns, 14.8&nbsp;GB single Parquet file). Per-query ratios add 10&nbsp;ms to both engines before dividing, matching ClickBench's scoring formula so sub-millisecond metadata queries do not dominate the geometric mean.</p>

<hr>

<h2>1. Native CI: 43 ClickBench queries vs DuckDB 2.0.1 <span class="tag established">Established</span></h2>
<p><code>.github/workflows/bench.yml</code> runs on every push to <code>main</code> on GitHub's hosted 4-vCPU / 16&nbsp;GB Linux runners (x86-64 and arm64). Both WCOL and the official DuckDB 2.0.1 CLI (verified by SHA-256) receive 4 threads and a 12&nbsp;GiB memory budget. Each query runs in its own process per engine; the recorded time is the fastest of 5 runs. Each run plans the query, with Parquet metadata warm in both engines (<code>FooterCache</code> in WCOL, <code>SET parquet_metadata_cache=true</code> in DuckDB). Every answer is verified against DuckDB's oracle cache except Q17 (unordered <code>LIMIT 10</code>, timed only).</p>

<div class="table-scroll">
<table class="bench-table">
<thead>
  <tr><th>Date</th><th>Arch</th><th>Runner CPU</th><th>Commit</th><th class="num">WCOL</th><th class="num">DuckDB 2.0.1</th><th class="num">Geomean</th><th class="num">WCOL faster</th><th>Raw</th></tr>
</thead>
<tbody>
${historyRows}
</tbody>
</table>
</div>
<p class="small muted">Note on runner variance: shared GitHub runners assign different CPUs across runs (EPYC 7763 / 9V45 / 9V74 / Xeon 6975P-C on x86-64; Neoverse-N2 / V3 on arm64) and wall-clock times move 10–20%. Always compare ratios within the same job, or across commits that drew the same CPU (e.g. <code>d6587cf</code> vs <code>dbf2467</code> above). On a separate 1&nbsp;GiB CI run (<a href="https://github.com/davidgtonge/wcol/actions/runs/50595273163">50595273163</a>), both engines finished all 43 queries with geometric means of <code>0.644×</code> (x86-64) and <code>0.647×</code> (arm64). WCOL refused 6 of the 43 at 0.5&nbsp;GiB in the same run, and 28 at 0.25&nbsp;GiB, before starting them: their tasks need more than that. That is why GitHub marks the run as failed.</p>

<figure class="figure">
  ${d.ciRatioSvg}
  <figcaption>${ciRatioCaption(x, arm)}</figcaption>
</figure>

<details>
  <summary>Per-query timings (ms) — CI commit ${x.commit} (x86-64 &amp; arm64, all 43 queries)</summary>
  <div class="table-scroll">
    ${renderCiComparisonTable(x, arm)}
  </div>
</details>

<hr>

<h2>2. Memory-budget sweep (16 cores, 2–64 GiB) <span class="tag preliminary">Preliminary lab</span></h2>
<p>Measured on a GCP <code>c4n-standard-48-lssd</code> VM (Intel Xeon Platinum 8581C, local NVMe), pinned to 16 cores, one run per query at each budget (2026-12-15, WCOL <code>a2a62a3</code> vs DuckDB 1.3.2; not yet repeated against DuckDB 2.0.1). Totals sum the ${d.memorySweep.commonQueries} queries both engines completed at every budget.</p>

<figure class="figure">
  ${d.memorySvg}
  <figcaption>Cutting the budget from 8&nbsp;GiB to 2&nbsp;GiB moves WCOL from 10.0&nbsp;s to 10.2&nbsp;s while DuckDB 1.3.2 increases from 7.37&nbsp;s to 27.7&nbsp;s (Q32 alone: 1.9&nbsp;s WCOL / 1.8&nbsp;GiB peak spill vs 19.9&nbsp;s DuckDB / 5.7&nbsp;GiB peak spill).</figcaption>
</figure>

<div class="table-scroll">
<table class="bench-table">
<thead><tr><th class="num">Budget</th><th class="num">WCOL (a2a62a3)</th><th class="num">DuckDB 1.3.2</th><th class="num">WCOL / DuckDB</th></tr></thead>
<tbody>
${memRows}
</tbody>
</table>
</div>
<ul>
  <li><strong>Honest accounting of failures and refusals at 2&nbsp;GiB:</strong> DuckDB 1.3.2 ran out of memory on <code>Q33</code>; WCOL completed <code>Q33</code> in ${d.memorySweep.q33WcolAt2GiB?.toFixed(1) ?? "13.6"}&nbsp;s by spilling. WCOL <code>a2a62a3</code> refused <code>${d.memorySweep.refusedAt2GiB.join(", ")}</code> before opening because their scan floors (2.20–2.31&nbsp;GB) exceeded the 2.15&nbsp;GB budget; commit <code>fb9ece7</code> subsequently cut top-k floors by granting kept-row buffers on demand, though those queries have not been rerun at 2&nbsp;GiB on full hits.</li>
</ul>

<hr>

<h2>3. Core-count scaling (2 to 16 cores, 8 GiB) <span class="tag preliminary">Preliminary lab</span></h2>
<p>Measured on the same GCP <code>c4n-standard-48-lssd</code> VM at an 8&nbsp;GiB budget (median of 2 rounds, each the fastest of 3 runs; 33 ClickBench queries supported at <code>a2a62a3</code> vs DuckDB 1.3.2).</p>

<figure class="figure">
  ${d.scalingSvg}
  <figcaption>Wall-clock total and scaling factor relative to 2 cores. There is no single-core full-hits run yet; CI checks 1-thread correctness on the 500k sample.</figcaption>
</figure>

<div class="table-scroll">
<table class="bench-table">
<thead><tr><th class="num">Cores</th><th class="num">WCOL (s)</th><th class="num">WCOL speedup</th><th class="num">DuckDB 1.3.2 (s)</th><th class="num">DuckDB speedup</th><th class="num">WCOL / DuckDB</th></tr></thead>
<tbody>
${scaleRows}
</tbody>
</table>
</div>
<p class="small muted">Hardware counter profiling (<code>perf stat</code>, <a href="/results/instructions-per-row.csv">instructions-per-row.csv</a>) at <code>a2a62a3</code> showed WCOL retired more instructions per row than DuckDB on high-cardinality group-bys (e.g. 690 vs 249 on Q4; 3,408 vs 1,052 on Q32) at higher IPC—confirming the gap was per-core work rather than multi-core contention, which motivated the subsequent columnar batch hot path and CI speedups above.</p>

<hr>

<h2>4. ClickHouse comparison (hot) <span class="tag preliminary">Preliminary lab</span></h2>
<p>In a one-off lab run (draft <a href="https://github.com/davidgtonge/wcol/pull/59">PR #59</a>, commit <code>dbf2467</code>, run <a href="https://github.com/davidgtonge/wcol/actions/runs/50533226879">50533226879</a>) using ClickBench's page-cache-drop protocol (4 threads, 12&nbsp;GiB), ClickHouse 27.1.1.914 was substantially faster on hot runs:</p>

<div class="table-scroll">
<table class="bench-table">
<thead><tr><th>Arch</th><th>CPU</th><th class="num">ClickHouse hot</th><th class="num">WCOL hot</th><th class="num">DuckDB 2.0.1 hot</th><th class="num">WCOL / CH geo</th><th class="num">DuckDB / CH geo</th><th class="num">WCOL &lt; CH</th></tr></thead>
<tbody>
${chRows}
</tbody>
</table>
</div>
<p class="small muted">ClickHouse leads most on high-cardinality group-bys and exact distinct counts. ${d.clickhouse.map((r) => `On ${r.arch}, WCOL took these multiples of ClickHouse's time: ${r.largestDeficits.map((q) => `${q.query} ${q.ratio.toFixed(1)}×`).join(", ")}.`).join(" ")} DuckDB started a fresh process per try per ClickBench's <code>duckdb-parquet</code> script, so its hot times include footer reads. Raw data: <a href="/results/hot-lab-clickhouse-dbf2467.csv">hot-lab-clickhouse-dbf2467.csv</a>.</p>

<hr>

<h2>5. Distributed Cloudflare execution vs Amazon Athena <span class="tag preliminary">Older deploy (${d.cfCold.commit})</span></h2>
<p>Measured on hosted Cloudflare Workers against full 14.8&nbsp;GB <code>hits.parquet</code> in R2 (2026-12-16, deploy <code>${d.cfCold.commit}</code>, when <code>main</code> supported 39 ClickBench queries; <code>main</code>'s 43-query improvements have not been redeployed yet). Baseline is ClickBench's published Amazon Athena (single Parquet) hot time.</p>

<div class="table-scroll">
<table class="bench-table">
<thead><tr><th>Configuration</th><th class="num">Queries</th><th class="num">WCOL total</th><th class="num">Athena hot</th><th class="num">Geomean</th><th class="num">WCOL faster</th><th>Failed / missing</th></tr></thead>
<tbody>
  <tr>
    <td>Production cold (fresh DOs &amp; containers, 0 idle cost)</td>
    <td class="num">${d.cfCold.completed}</td>
    <td class="num">${d.cfCold.wcolTotal.toFixed(1)} s</td>
    <td class="num">${d.cfCold.athenaTotal.toFixed(1)} s</td>
    <td class="num">${d.cfCold.geoMean.toFixed(2)}×</td>
    <td class="num">${d.cfCold.wcolFaster} / ${d.cfCold.completed}</td>
    <td>Failed: ${d.cfCold.failedQueries.join(", ")} (8 MiB cap)</td>
  </tr>
  <tr>
    <td>Measurement warm pool (client wall time)</td>
    <td class="num">${d.cfHot.completed}</td>
    <td class="num">${d.cfHot.wcolTotal.toFixed(1)} s</td>
    <td class="num">${d.cfHot.athenaTotal.toFixed(1)} s</td>
    <td class="num">${d.cfHot.geoMean.toFixed(2)}×</td>
    <td class="num">${d.cfHot.wcolFaster} / ${d.cfHot.completed}</td>
    <td>Failed: ${d.cfHot.failedQueries.join(", ")}</td>
  </tr>
  <tr>
    <td>Measurement warm pool (server-side only, excl. client/plan)</td>
    <td class="num">${d.cfHot.completed}</td>
    <td class="num">${d.cfHot.serverTotal?.toFixed(1)} s</td>
    <td class="num">${d.cfHot.athenaTotal.toFixed(1)} s</td>
    <td class="num win">${d.cfHot.serverGeoMean?.toFixed(2)}×</td>
    <td class="num">${d.cfHot.serverFaster} / ${d.cfHot.completed}</td>
    <td>Not like-for-like with Athena client time</td>
  </tr>
</tbody>
</table>
</div>
<p class="small"><strong>Why Q9 and Q17 failed on <code>${d.cfCold.commit}</code>:</strong> The coordinator capped JSON finaliser input from all reducers at 8&nbsp;MiB combined; <code>main</code> has since raised that limit to 1&nbsp;MiB per reducer (8&nbsp;MiB minimum). Q21, Q22, Q28, and Q39 were not yet on <code>main</code> when deployed.</p>

<h3>Durable Object spill vs container reducers</h3>
<p class="small">For queries whose group state overflows Durable Object isolates (128&nbsp;MB limit), spilling to R2 works reliably but becomes I/O-bound during rebuild; routing those reducers to 64 <code>basic</code> containers eliminates R2 spill latency (measured 2026-12-14 at <code>fc9a2f2</code>, <a href="/results/cloudflare-hosted.csv">cloudflare-hosted.csv</a>):</p>
<div class="table-scroll">
<table class="bench-table">
<thead><tr><th>Query</th><th class="num">128 Reducer DOs (R2 spill, 2 runs)</th><th class="num">R2 spill volume</th><th class="num">64 Basic Containers</th></tr></thead>
<tbody>
  <tr><td>Q13</td><td class="num">8.9 s / 11.6 s</td><td class="num">29–60 MiB</td><td class="num win">5.1 s</td></tr>
  <tr><td>Q16</td><td class="num">12.5 s / 21.4 s</td><td class="num">74–138 MiB</td><td class="num win">4.1 s</td></tr>
  <tr><td>Q32</td><td class="num">23.1 s / 19.7 s</td><td class="num">0.9 GiB</td><td class="num win">6.4 s</td></tr>
  <tr><td>Q33</td><td class="num">41.1 s / 44.9 s</td><td class="num">2.7 GiB (17.8k reads)</td><td class="num win">6.4 s</td></tr>
</tbody>
</table>
</div>
<p class="small muted"><strong>Estimated cost (DO-only run, 2026-11-22):</strong> List-price estimate across 17 queries with recorded R2 bytes came to ~$0.040 for WCOL (DO duration + R2 reads/spill writes) vs ~$0.057 for Athena ($5/TB scanned)—0.7× overall, though heavy spilling group-bys cost up to 1.7× Athena while selective queries cost as little as 0.2×. Container-reducer runs have not yet been costed.</p>

<hr>

<h2>6. WebAssembly binary sizes <span class="tag established">CI-enforced</span></h2>
<p><code>scripts/build-split-wasm.mjs</code> enforces hard raw and gzipped byte ceilings on every CI build and verifies that <code>wcol_node.wasm</code> exports zero planner symbols. Optional Parquet page codecs (gzip via <code>miniz_oxide</code>, zstd via <code>libzstd</code>) are opt-in so the default build stays compact. The sizes below are what CI's <code>npm run build</code> printed at <code>${d.wasmSizes[0]?.commit}</code> (run <a href="https://github.com/davidgtonge/wcol/actions/runs/${d.wasmSizes[0]?.run}">${d.wasmSizes[0]?.run}</a>), from <a href="/results/wasm-sizes.csv">wasm-sizes.csv</a>; CI does not build the opt-in codec variants.</p>

<figure class="figure">
  ${d.wasmSvg}
</figure>

<div class="table-scroll">
<table class="bench-table">
<thead><tr><th>Module / Codec configuration</th><th class="num">Raw bytes</th><th class="num">Gzipped bytes</th><th class="num">CI gzip ceiling</th></tr></thead>
<tbody>
${wasmRows}
</tbody>
</table>
</div>

<hr>

<h2>7. Reproducibility, speed gate &amp; raw data</h2>
<p>Every pull request runs a deterministic <strong>speed gate</strong> (<code>npm run gate:speed -- --instructions</code>) on the 500k sample under Valgrind Cachegrind and exact work counters (decompressed bytes, materialised bytes, spilled bytes, allocations, host copies, and retired instructions; work counters have no slack, memory 1–3%, instructions 1%)—catching regressions without wall-clock noise.</p>
<pre><code># Reproduce CI full-hits benchmark against DuckDB CLI (requires hits.parquet)
RUNS=5 THREADS=4 BUDGET_GIB=12 npx tsx scripts/native-vs-duckdb.ts hits.parquet

# Reproduce local 500k native benchmark &amp; DuckDB oracle checks
npm run bench:native -- --answers

# Reproduce deterministic work counters &amp; Cachegrind instruction counts
npm run gate:speed -- --instructions</code></pre>

<h3>Raw CSV &amp; SVG artifacts</h3>
<ul class="doc-list mono small">
  <li><a href="/results/${d.ci.latestFile}">${d.ci.latestFile}</a> — latest CI full hits (x86-64 &amp; arm64, 43 queries)</li>
  <li>${d.ci.history
    .map((r) => r.file)
    .filter((f, i, all) => f !== d.ci.latestFile && all.indexOf(f) === i)
    .reverse()
    .map((f) => `<a href="/results/${f}">${f}</a>`)
    .join(" · ")} — CI progression</li>
  <li><a href="/results/duckdb-comparisons.csv">duckdb-comparisons.csv</a> — GCP core scaling (Run B) &amp; memory-budget sweep (Run C)</li>
  <li><a href="/results/hot-lab-clickhouse-dbf2467.csv">hot-lab-clickhouse-dbf2467.csv</a> — ClickHouse 27.1 vs WCOL vs DuckDB 2.0.1 lab run</li>
  <li><a href="/results/cloudflare-vs-athena-cold.csv">cloudflare-vs-athena-cold.csv</a> · <a href="/results/cloudflare-vs-athena-hot.csv">cloudflare-vs-athena-hot.csv</a> · <a href="/results/cloudflare-hosted.csv">cloudflare-hosted.csv</a> — Cloudflare runs</li>
  <li><a href="/results/instructions-per-row.csv">instructions-per-row.csv</a> · <a href="/results/batch-hot-path-ab.csv">batch-hot-path-ab.csv</a> — microarchitectural measurements</li>
  <li><a href="/docs/benchmarks/">Full benchmark notes (markdown)</a> · <a href="/docs/ci/">CI workflow documentation</a></li>
</ul>
`;
}

function docsIndexBody(): string {
  return `
<h1>Documentation</h1>
<p class="lead">Installation, CLI and API usage, SQL &amp; Parquet support, and host documentation generated directly from the repository.</p>

<h2>Quickstart</h2>
<h3>1. Native CLI (Rust)</h3>
<p>Requires the Rust toolchain pinned in <code>rust/rust-toolchain.toml</code>. On x86-64 Linux, release binaries target <code>x86-64-v3</code> (AVX2/BMI2); override with <code>RUSTFLAGS='-C target-cpu=x86-64'</code> for older CPUs.</p>
<pre><code>git clone https://github.com/davidgtonge/wcol.git &amp;&amp; cd wcol/rust
cargo run --release -p wcol --features native --bin native_run -- \\
  ../data/hits_subset_500k.parquet \\
  'SELECT RegionID, COUNT(DISTINCT UserID) AS users FROM hits GROUP BY RegionID ORDER BY users DESC LIMIT 10' \\
  --memory 1073741824 --threads 4</code></pre>

<h3>2. WebAssembly &amp; local browser demo</h3>
<p>Requires Node 22.12+, the <code>wasm32-unknown-unknown</code> Rust target, and <code>wasm-opt</code> (Binaryen).</p>
<pre><code>rustup target add wasm32-unknown-unknown
(cd rust &amp;&amp; cargo fetch)
npm ci
npm run build             # node + coordinator Wasm and Cloudflare Worker bundles
npm run build:browser     # bundle browser demo into dist/browser
npm run serve:browser     # serve locally at http://localhost:8790</code></pre>
<p class="small muted">Optional codecs for <code>wcol_node.wasm</code>: <code>npm run build:node-wasm:gzip</code>, <code>npm run build:node-wasm:zstd</code>, or <code>node scripts/build-split-wasm.mjs node gzip,zstd</code>.</p>

<h3>3. Cloudflare Workers deployment</h3>
<pre><code># Configure [[r2_buckets]] in cloudflare/wrangler.toml and wrangler.node.toml
npm run build:wasm
npm run deploy            # cross-compiles native container reducer + deploys node &amp; coordinator Workers
npx wrangler secret put WCOL_API_TOKEN --config cloudflare/wrangler.toml</code></pre>

<hr>

<h2>SQL &amp; Parquet support</h2>
<div class="table-scroll">
<table class="data-table">
<thead><tr><th>Area</th><th>Supported</th><th>Not supported / limits</th></tr></thead>
<tbody>
  <tr>
    <td>Queries</td>
    <td><code>SELECT</code> over one source table (one or multiple Parquet files, same schema); <code>WHERE</code>, <code>GROUP BY</code>, <code>HAVING</code>, <code>ORDER BY</code>, <code>LIMIT</code>, <code>OFFSET</code>; <code>INNER</code>/<code>LEFT JOIN</code>, <code>INTERSECT</code>, <code>EXCEPT</code> and <code>[NOT] EXISTS</code> where they fuse on that table's group keys</td>
    <td>Other joins (<code>RIGHT</code>, <code>FULL</code>, <code>CROSS</code>, <code>NATURAL</code>, comma joins, a second source table), <code>UNION</code></td>
  </tr>
  <tr>
    <td>Aggregates</td>
    <td><code>COUNT(*)</code>, <code>COUNT(x)</code>, <code>COUNT(DISTINCT x)</code>, <code>APPROX_COUNT_DISTINCT(x)</code> (HLL), <code>SUM</code>, <code>AVG</code>, <code>MIN</code>, <code>MAX</code> (incl. text byte-order up to 16 KiB)</td>
    <td>Filtered aggregates (<code>FILTER</code>), median/percentile</td>
  </tr>
  <tr>
    <td>Expressions</td>
    <td>Arithmetic, comparisons, <code>AND</code>/<code>OR</code>/<code>NOT</code>, <code>IS [NOT] NULL</code>, <code>IN</code>, <code>BETWEEN</code>, <code>LIKE</code>, <code>LENGTH</code>, <code>LOWER</code>/<code>UPPER</code>, <code>TRIM</code>, <code>REPLACE</code>, <code>SUBSTRING</code>, <code>||</code>, <code>REGEXP_REPLACE</code> &amp; regex filters, <code>CASE WHEN</code> of integers or text, <code>COALESCE</code>, <code>NULLIF</code>, <code>EXTRACT</code>, <code>DATE_TRUNC</code>, <code>ROUND</code></td>
    <td><code>CASE x WHEN v</code>, floats in <code>CASE</code>, <code>LIKE ... ESCAPE</code>, RE2 ASCII shorthand classes (<code>\\w</code>, <code>\\d</code>, <code>\\s</code>, <code>\\b</code> refused for semantic parity)</td>
  </tr>
  <tr>
    <td>Subqueries &amp; CTEs</td>
    <td><code>WITH</code> CTEs, derived tables in <code>FROM</code>, non-correlated <code>IN (SELECT ...)</code> (up to 65,536 numbers / 4 MiB) and value subqueries (at most 16 subqueries, CTEs and queries in <code>FROM</code> per query); <code>EXISTS</code> correlated on one equality</td>
    <td>Other correlated subqueries, <code>WITH RECURSIVE</code>, subqueries returning TIME/TIMESTAMP/DECIMAL/UUID</td>
  </tr>
  <tr>
    <td>Window functions</td>
    <td><code>ROW_NUMBER()</code>, <code>RANK()</code>, <code>DENSE_RANK()</code>, <code>COUNT</code>/<code>SUM</code>/<code>AVG OVER</code> with any <code>ROWS</code> frame, <code>LAG</code>/<code>LEAD(x[, k])</code> of a plain number</td>
    <td><code>MIN</code>/<code>MAX OVER</code> (but of a single row <code>k</code> before), <code>RANGE</code> frames with offsets, <code>GROUPS</code> frames, <code>LAG</code>/<code>LEAD</code> of text, with a default or a column offset</td>
  </tr>
  <tr>
    <td>Parquet types</td>
    <td>Flat columns: <code>BOOLEAN</code>, signed/unsigned ints, <code>FLOAT</code>, <code>DOUBLE</code>, <code>STRING</code>/<code>JSON</code>/<code>ENUM</code>, <code>DATE</code>, <code>TIME</code>, <code>TIMESTAMP</code>, <code>DECIMAL(≤18)</code>, <code>UUID</code></td>
    <td>Nested types (LIST, MAP, STRUCT), <code>FLOAT16</code>, <code>INTERVAL</code>, <code>DECIMAL(&gt;18)</code></td>
  </tr>
  <tr>
    <td>Parquet codecs</td>
    <td>Uncompressed, Snappy (default); GZIP (<code>miniz_oxide</code>) &amp; ZSTD (<code>libzstd</code>) opt-in</td>
    <td>Brotli, LZO, LZ4_RAW</td>
  </tr>
  <tr>
    <td>Outputs &amp; ML</td>
    <td>JSON (<code>rowCap</code>), Parquet export (single or Hive <code>partitionBy</code> with atomic manifest), optional <code>CREATE MODEL ... k-means</code></td>
    <td><code>kmeans</code> off by default in native builds (enable <code>--features kmeans</code>)</td>
  </tr>
</tbody>
</table>
</div>

<hr>

<h2>APIs</h2>
<h3>Cloudflare HTTP Job API</h3>
<pre><code>curl -X POST "$WCOL_BASE_URL/jobs" \\
  -H "authorization: Bearer $WCOL_API_TOKEN" \\
  -d '{
    "idempotencyKey": "hits-top-regions",
    "sources": { "hits": { "bucket": "output", "key": "hits.parquet" } },
    "sql": "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY RegionID ORDER BY u DESC LIMIT 10",
    "output": { "format": "json", "rowCap": 1000 }
  }'</code></pre>
<p class="small">Synchronous <code>json</code> jobs return inline within <code>WCOL_JOB_SYNC_MS</code> (10&nbsp;s default); longer jobs and Parquet exports return <code>202</code> with a <code>jobId</code> polled at <code>GET /jobs/{jobId}</code> or watched live at <code>GET /jobs/{jobId}/live</code>. Every error carries a typed <code>errorClass</code> (<code>refused</code>, <code>bad_input</code>, <code>retryable</code>, <code>bug</code>).</p>

<h3>Browser JavaScript API</h3>
<pre><code>import { createWcol } from "./wcol.js";

const wcol = createWcol();
const answer = await wcol.query(
  "SELECT RegionID, COUNT(*) AS c FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10",
  fileOrUrl, // local File/Blob or HTTP Range URL
  { table: "hits", memoryBytes: 1024 * 1024 * 1024, rowCap: 1000 },
);</code></pre>

<hr>

<h2>Repository reference documents</h2>
<ul class="doc-list">
  <li><a href="/docs/job-api/">Job API &amp; SQL surface</a> — endpoints, tuning hints, logical types, Parquet manifests, <code>CREATE MODEL</code>, error classes</li>
  <li><a href="/docs/native-host/">Native multi-core host</a> — task scheduling, zero-copy edges, I/O threads, memory floors &amp; grants</li>
  <li><a href="/docs/deploy/">Deploy to Cloudflare</a> — Wrangler setup, container reducer cross-compilation, limits</li>
  <li><a href="/docs/ci/">CI workflows</a> — <code>check</code>, <code>speed-gate</code>, <code>answers</code>, and <code>full hits</code></li>
  <li><a href="/docs/architecture-repo/">Architecture overview (repo)</a> — end-to-end distributed execution on Workers</li>
  <li><a href="/docs/benchmarks/">Benchmark notes</a> — historical runs, ClickBench bridge, Athena comparison</li>
  <li><a href="https://github.com/davidgtonge/wcol/blob/main/AGENTS.md">AGENTS.md</a> — engineering principles &amp; contributor invariants</li>
</ul>
`;
}

function engineeringListItems(entries: SiteData["engineering"], showSummary = false): string {
  return entries
    .map((e) => {
      const sub =
        showSummary && e.summary
          ? `<span class="exp-summary">${escapeHtml(e.summary)}</span>`
          : "";
      const kindClass = escapeHtml(e.kind.toLowerCase());
      return `<li><span class="badge badge-${kindClass}">${escapeHtml(e.kind)}</span><span><a href="${e.href}">${escapeHtml(e.title)}</a>${sub}</span></li>`;
    })
    .join("\n");
}

function engineeringBody(catalog: SiteData["engineering"]): string {
  const areaSections = entriesByArea(catalog)
    .map(
      ({ area, entries }) => `
<h2 id="${area.id}">${escapeHtml(area.title)}</h2>
<p class="small muted">${escapeHtml(area.description)}</p>
<ul class="engineering-list">
${engineeringListItems(entries, true)}
</ul>`,
    )
    .join("\n");

  const essays = essayAndExplainerEntries(catalog);
  const curated = curatedEntries(catalog);
  return `
<h1>Engineering diary</h1>
<p class="lead">Concise design records and architectural experiments grouped by area. Every note follows the same three-part structure: hypothesis, what was tried and measured, and the decision.</p>
${areaSections}

<h2 id="essays">Interactive explainers</h2>
<ul class="engineering-list">
${engineeringListItems(essays, true)}
</ul>

<h2 id="links">Benchmarks &amp; links</h2>
<ul class="engineering-list">
${engineeringListItems(curated, false)}
</ul>
`;
}

function playgroundBody(hasBuild: boolean, payloadGz: number): string {
  const examples = `
<h2>Sample queries</h2>
<p class="small muted">Load the 500,000-row ClickBench sample (<code>hits_subset_500k.parquet</code>) or drop in any local Parquet file, then try:</p>
<pre><code>-- Q8: Top regions by exact distinct users
SELECT RegionID, COUNT(DISTINCT UserID) AS u
FROM hits
GROUP BY RegionID
ORDER BY u DESC
LIMIT 10

-- Q20: Substring filter (runs directly over Parquet dictionary entries)
SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%'

-- Q23: Two-pass late materialisation top-k over wide rows
SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10

-- Window function: number each region's searches, latest first
SELECT RegionID, SearchPhrase, ROW_NUMBER() OVER (PARTITION BY RegionID ORDER BY EventTime DESC, WatchID) AS rn
FROM hits
WHERE SearchPhrase &lt;&gt; ''
ORDER BY RegionID, rn
LIMIT 20</code></pre>
`;

  if (hasBuild) {
    return `
<h1>Playground</h1>
<p class="lead">Run SQL over Parquet directly in your browser. Wasm (${(payloadGz / 1_000_000).toFixed(2)}&nbsp;MB gzipped) loads only on this page inside a dedicated Web Worker; local files never leave your machine.</p>
<iframe class="playground-frame" title="WCOL browser demo" src="/playground/app/"></iframe>
<p class="small muted"><a href="/playground/app/">Open it on its own page</a>, which is easier on a phone.</p>
${examples}
`;
  }
  return `
<h1>Playground</h1>
<p class="lead">Execute SQL over the 500k-row ClickBench Parquet sample or your own local files inside a Web Worker, reporting wall time, planning time, execution time, bytes read, and peak Wasm memory.</p>
<p>Wasm binaries are not bundled in this HTML-only preview build so reading pages stay fast and zero-JS. Build with <code>--playground</code> (as CI does) to embed the live interactive engine here:</p>
<pre><code>npm run build:wasm
npm run build:browser
npm run build:site -- --playground
npx wrangler pages dev site/dist</code></pre>
${examples}
`;
}

function main() {
  const engineering = buildEngineeringCatalog(ROOT);

  fs.rmSync(DIST, { recursive: true, force: true });
  fs.mkdirSync(DIST, { recursive: true });
  copyTree(path.join(SITE, "assets"), path.join(DIST, "assets"));
  // Markdown there is draft prose (doing-less-work.md), not a published page.
  copyTree(path.join(ROOT, "docs/explainers"), path.join(DIST, "explainers"), (name) => !name.endsWith(".md"));
  redirectOldExplainers();
  copyTree(path.join(ROOT, "docs/results"), path.join(DIST, "results"));

  const resultsDir = path.join(ROOT, "docs/results");
  const ci = loadAllCiRuns(resultsDir);
  const comparisons = loadDuckdbComparisons(path.join(resultsDir, "duckdb-comparisons.csv"));
  const scaling = scalingFromComparisons(comparisons);
  const memorySweep = memorySweepFromComparisons(comparisons);
  const clickhouse = loadClickHouseLab(path.join(resultsDir, "hot-lab-clickhouse-dbf2467.csv"));
  const cfCold = loadCloudflareAthena(path.join(resultsDir, "cloudflare-vs-athena-cold.csv"), "cold");
  const cfHot = loadCloudflareAthena(path.join(resultsDir, "cloudflare-vs-athena-hot.csv"), "hot");
  const wasmSizes = wasmSizeData(path.join(resultsDir, "wasm-sizes.csv"));
  const matrix = featureMatrix(path.join(resultsDir, "feature-matrix.csv"));
  const loc = productionLoc();

  const memorySvg = memoryBudgetSvg(memorySweep);
  const scalingSvg = coreScalingSvg(scaling);
  const ciRatioSvg = ciRatioProfileSvg(ci.latest.x86, ci.latest.arm);
  const wasmSvg = wasmSizeSvg(wasmSizes);

  fs.writeFileSync(path.join(DIST, "results/generated-memory-budget.svg"), memorySvg);
  fs.writeFileSync(path.join(DIST, "results/generated-scaling.svg"), scalingSvg);
  fs.writeFileSync(path.join(DIST, "results/generated-ci-ratios.svg"), ciRatioSvg);
  fs.writeFileSync(path.join(DIST, "results/generated-wasm-sizes.svg"), wasmSvg);

  const browserBuilt = withPlayground && fs.existsSync(path.join(ROOT, "dist/browser/index.html"));
  if (browserBuilt) {
    const app = path.join(DIST, "playground/app");
    copyTree(path.join(ROOT, "dist/browser"), app);
    fs.mkdirSync(path.join(app, "data"));
    fs.copyFileSync(path.join(ROOT, "data/hits_subset_500k.parquet"), path.join(app, "data/hits_subset_500k.parquet"));
  }

  const data: SiteData = {
    engineering,
    ci,
    scaling,
    memorySweep,
    clickhouse,
    cfCold,
    cfHot,
    wasmSizes,
    matrix,
    loc,
    memorySvg,
    scalingSvg,
    ciRatioSvg,
    wasmSvg,
  };

  writeRoute("/", page("Columnar SQL Execution Engine", "/", homeBody(data), { wide: true }));
  writeRoute("/architecture/", page("Architecture", "/architecture/", architectureBody(loc), { wide: true }));
  writeRoute("/benchmarks/", page("Benchmarks", "/benchmarks/", benchmarksBody(data), { wide: true }));
  writeRoute("/docs/", page("Documentation", "/docs/", docsIndexBody(), { wide: true }));
  writeRoute("/engineering/", page("Engineering diary", "/engineering/", engineeringBody(engineering), { wide: true }));
  writeRoute("/playground/", page("Playground", "/playground/", playgroundBody(browserBuilt, wasmSizes.reduce((t, e) => t + e.gzipBytes, 0)), { wide: true }));

  const docsParent = { href: "/docs/", label: "Documentation" };
  const engParent = { href: "/engineering/", label: "Engineering diary" };

  const docs: { title: string; route: string; rel: string }[] = [
    { title: "Native multi-core host", route: "/docs/native-host/", rel: "docs/native-host.md" },
    { title: "Job API", route: "/docs/job-api/", rel: "docs/job-api.md" },
    { title: "Deploy to Cloudflare", route: "/docs/deploy/", rel: "docs/deploy.md" },
    { title: "CI", route: "/docs/ci/", rel: "docs/ci.md" },
    { title: "Architecture (repository)", route: "/docs/architecture-repo/", rel: "docs/architecture.md" },
    { title: "Benchmark notes", route: "/docs/benchmarks/", rel: "docs/benchmarks.md" },
  ];
  const diary = engineeringDocsToRender(engineering).flatMap((e) => (e.rel ? [{ ...e, rel: e.rel }] : []));
  const routes = new Map([...docs.map((d) => [d.rel, d.route] as const), ...diary.map((e) => [e.rel, e.href] as const)]);
  for (const d of docs) mdDoc(d.title, d.route, d.rel, docsParent, routes);
  for (const e of diary) mdDoc(e.title, e.href, e.rel, engParent, routes);

  console.log(
    `wrote ${DIST} (CI ${ci.latest.x86.commit}: x86=${ci.latest.x86.wcolTotal.toFixed(1)}s geomean=${ci.latest.x86.geoMean.toFixed(3)}, arm=${ci.latest.arm?.wcolTotal.toFixed(1)}s geomean=${ci.latest.arm?.geoMean.toFixed(3)}, engineering entries=${engineering.length})`,
  );
}

main();
