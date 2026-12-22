/** The site's pages. Scaling is in scaling.ts. */

import { shellHtml } from "../src/browser/highlight.ts";
import { type BenchRow, type BenchRun, geomean, ratioChart, timingsTable, totalSeconds } from "./bench.ts";

export const GITHUB = "https://github.com/davidgtonge/wcol";
export const MAIN = `${GITHUB}/blob/main`;

const NAV = [
  ["/", "WCOL"],
  ["/playground/", "Playground"],
  ["/how-it-works/", "How it works"],
  ["/benchmarks/", "Benchmarks"],
  ["/scaling/", "Scaling"],
  ["/docs/", "Docs"],
] as const;

type Route = (typeof NAV)[number][0];
type Runs = { readonly x86: BenchRun; readonly arm: BenchRun };

function nav(current: Route): string {
  const links = NAV.map(([href, label]) => `<a href="${href}"${href === current ? ' aria-current="page"' : ""}>${label}</a>`);
  return `<nav class="site-nav" aria-label="Site">${links.join("")}</nav>`;
}

export function page(route: Route, title: string, body: string): string {
  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${route === "/" ? title : `${title} · WCOL`}</title>
<meta name="description" content="A SQL engine for Parquet files, written in Rust. It runs natively, in the browser and on Cloudflare.">
<link rel="icon" href="data:,">
<link rel="stylesheet" href="/nav.css">
<link rel="stylesheet" href="/site.css">
<script type="module" src="/copy.js"></script>
</head>
<body>
${nav(route)}
<main>
${body}
</main>
</body>
</html>
`;
}

/** The browser demo's own page, with the site's links above it. */
export function playground(app: string): string {
  return app
    .replace("</head>", '<link rel="stylesheet" href="/nav.css">\n</head>')
    .replace("<body>", `<body>\n${nav("/playground/")}`)
    .replace(/<title>.*<\/title>/, "<title>Playground · WCOL</title>");
}

const runLink = (run: string, text: string) => `<a href="${GITHUB}/actions/runs/${run}">${text}</a>`;

const LATEST = `${GITHUB}/releases/latest/download`;

const DOWNLOADS = [
  ["wcol-linux-x86_64.tar.gz", "Linux x64"],
  ["wcol-linux-aarch64.tar.gz", "Linux arm64"],
  ["wcol-macos-aarch64.tar.gz", "Mac (Apple silicon)"],
  ["wcol-windows-x86_64.zip", "Windows x64"],
] as const;

const snippet = (commands: string) => `<div class="snippet"><pre><code>${shellHtml(commands)}</code></pre></div>`;

const QUICKSTART = snippet(`curl -L ${LATEST}/wcol-linux-$(uname -m).tar.gz |
  tar xz
curl -LO ${GITHUB}/raw/main/data/hits_subset_500k.parquet
wcol-linux-$(uname -m)/native_run hits_subset_500k.parquet \\
  "SELECT RegionID, COUNT(*) AS n FROM hits GROUP BY RegionID ORDER BY n DESC LIMIT 5"`);

export function home({ x86, arm }: Runs): string {
  const row = (arch: string, run: BenchRun) =>
    `<tr><td>${arch} (${run.cpu})</td><td>${totalSeconds(run, "wcolMs")}</td><td>${totalSeconds(run, "duckdbMs")}</td></tr>`;
  return `<h1>WCOL</h1>
<p>WCOL is a SQL engine for Parquet files, written in Rust. The same engine runs as a native program, in the browser, and on Cloudflare.</p>
<p class="actions"><a class="primary" href="/playground/">Try it in your browser</a><a href="#download">Download</a><a href="${GITHUB}">GitHub</a></p>

<h2 id="download">Download</h2>
<p class="actions">${DOWNLOADS.map(([file, label]) => `<a href="${LATEST}/${file}">${label}</a>`).join("")}</p>
<p>Or, on Linux, fetch it with a 60 MB sample file and run a query:</p>
${QUICKSTART}
<p>On a Mac, use <code>wcol-macos-aarch64</code> in place of <code>wcol-linux-$(uname -m)</code>. If macOS blocks a copy you downloaded with a browser, run <code>xattr -d com.apple.quarantine native_run</code> in its folder.</p>

<h2>Speed</h2>
<p>Total time for ClickBench's 43 queries over 100 million rows, with 4 threads and 12 GiB of memory for each engine:</p>
<div class="scroll"><table>
<thead><tr><th>CPU</th><th>WCOL</th><th>DuckDB 2.0.1</th></tr></thead>
<tbody>${row("x86-64", x86)}${row("arm64", arm)}</tbody>
</table></div>
<p>ClickHouse is still faster. In a test on 19 December, an older build of WCOL took 2.0 times as long on x86-64 and 1.6 times on arm64 (<a href="${MAIN}/docs/benchmarks.md#against-clickhouse-in-a-lab-run">source</a>). These are our own runs, not ClickBench results. See ${runLink(x86.run, "the CI run")} or <a href="/benchmarks/">more detail</a>.</p>

<h2>Limits</h2>
<p>WCOL is experimental. Each query reads one table, and general joins are not supported. Unsupported SQL is refused with an error.</p>`;
}

export function howItWorks(): string {
  return `<h1>How it works</h1>
<p>WCOL turns a query into small tasks that pass data to one another. A large <code>GROUP BY</code> looks like this:</p>
<figure><img class="query" src="/query.svg" alt="A Parquet file feeds several scans. Their output is split by a hash of the group key between reducers, and a final step sorts, limits and formats the answer."></figure>

<h2>Planning</h2>
<p>WCOL first reads the file's footer, which holds the schema and statistics for each row group (a slice of the table's rows). From these it works out which columns to read, which row groups cannot match the <code>WHERE</code> clause, and how many tasks to run. The footer alone can answer a plain <code>COUNT(*)</code>.</p>

<h2>Scans</h2>
<p>Scans read the row groups in parallel. When a scan finishes one, it takes the next, so one slow scan does not hold up the rest. Each scan decodes the columns the query needs, filters them, and starts grouping at once. It then passes on partial totals instead of rows. Repeated text stays as short dictionary numbers for as long as possible, which is cheaper to compare than the text.</p>

<h2>Hash partitioning</h2>
<p>Every partial total is sent to a reducer chosen by a hash of its group key. All the parts of one group therefore meet in the same reducer, and reducers never need to talk to each other. If the planner expects few groups, it skips this step and one task merges everything.</p>

<h2>Memory and spill</h2>
<p>A query runs inside a memory budget. Before it starts, WCOL sets aside the least memory each task can work with, and refuses the query if that does not fit. Tasks get more as they need it, while there is some left. A reducer that runs out writes its groups out in partitions, to disk or to R2 storage on Cloudflare, then merges one partition at a time. A slow task makes the tasks that feed it wait, so data does not pile up between them.</p>

<h2>One engine, three hosts</h2>
<p>Tasks do no reading or networking of their own. They ask the program around them for data, and hand it their output. That lets the same tasks run in three places:</p>
<ul>
<li><strong>Native:</strong> on threads, reading local files and spilling to local disk.</li>
<li><strong>Browser:</strong> as WebAssembly in one background worker, reading a local file or a URL. It cannot spill, so it stops queries that would need to.</li>
<li><strong>Cloudflare:</strong> as WebAssembly in Durable Objects, which are small servers started on demand. They read files from R2 and stream to one another. Large groupings can go to containers.</li>
</ul>

<p>Read more in the <a href="${MAIN}/docs/architecture.md">architecture document</a> and the <a href="${GITHUB}/tree/main/docs/diary">notes on what we tried</a>.</p>`;
}

const ratioText = (rows: readonly BenchRow[]) => `${geomean(rows).toFixed(2)}×`;

export function benchmarks({ x86, arm }: Runs): string {
  const row = (arch: string, run: BenchRun) =>
    `<tr><td>${arch} (${run.cpu})</td><td>${totalSeconds(run, "wcolMs")}</td><td>${totalSeconds(run, "duckdbMs")}</td><td>${ratioText(run.rows)}</td><td>${run.rows.filter((r) => r.ratio < 1).length} of ${run.rows.length}</td></tr>`;
  const matched = (run: BenchRun) => run.rows.filter((r) => r.matched);
  const slower = x86.rows.filter((r) => r.ratio > 1).map((r) => r.query);
  return `<h1>Benchmarks</h1>
<p>ClickBench is 43 analytical queries over a table of 100 million page views. We run them in CI on its single 14.8 GB Parquet file. These are our own runs, not ClickBench results.</p>

<h2>Against DuckDB 2.0.1</h2>
<div class="scroll"><table>
<thead><tr><th>CPU</th><th>WCOL</th><th>DuckDB</th><th>WCOL / DuckDB</th><th>WCOL faster on</th></tr></thead>
<tbody>${row("x86-64", x86)}${row("arm64", arm)}</tbody>
</table></div>
<p>The ratio is the geometric mean over the queries, with 10 ms added to each time, as ClickBench does. Each engine had 4 threads and 12 GiB of memory on a 4-vCPU GitHub machine. Times are the fastest of five runs, with the file's footer already read.</p>
<p>WCOL's answers matched DuckDB's on ${matched(x86).length} queries. Q17 has a <code>LIMIT</code> without an <code>ORDER BY</code>, so it has many right answers and was only timed. It is also WCOL's largest lead: without it the ratios are ${ratioText(matched(x86))} and ${ratioText(matched(arm))}.</p>
<p>From ${runLink(x86.run, "this CI run")} of commit <a href="${GITHUB}/commit/${x86.commit}">${x86.commit}</a>. The numbers are in <a href="${MAIN}/docs/results/${x86.file}">one CSV file</a>.</p>

<h2>Query by query</h2>
<figure>
${ratioChart(x86, arm)}
<figcaption>WCOL's time over DuckDB's, on a log scale. Dots left of 1× are queries where WCOL was faster. Filled dots are x86-64, hollow ones arm64. On x86-64, DuckDB was faster on ${slower.join(", ")}.</figcaption>
</figure>
<details>
<summary>All timings, in milliseconds</summary>
<div class="scroll">${timingsTable(x86, arm)}</div>
</details>

<h2>With less memory</h2>
<p>On 20 December an older build ran the same queries with 1 GiB for each engine. Both finished all 43, and WCOL took 0.64× DuckDB's time on x86-64 and 0.65× on arm64. With 0.5 GiB WCOL refused 6 of the queries, and with 0.25 GiB it refused 28, because they need more than that to start. GitHub marks ${runLink("50595273163", "the run")} as failed for that reason.</p>

<h2>Against ClickHouse</h2>
<p>ClickHouse is faster. On 19 December we ran ClickHouse 27.1 and an older WCOL build on the same machines. WCOL took 2.0× ClickHouse's time on x86-64 and 1.6× on arm64, and was slower on 41 and 39 of the 43 queries. It is furthest behind on queries with many groups and on exact distinct counts. <a href="${MAIN}/docs/benchmarks.md#against-clickhouse-in-a-lab-run">Setup and results</a>.</p>

<h2>Run it yourself</h2>
<p>In a copy of the repository, with Rust, Node and the DuckDB command line installed, after <code>npm ci</code>:</p>
${snippet(`curl -O https://datasets.clickhouse.com/hits_compatible/hits.parquet
RUNS=5 THREADS=4 BUDGET_GIB=12 KILL_GIB=13 npx tsx scripts/native-vs-duckdb.ts hits.parquet`)}`;
}

export function docs(): string {
  return `<h1>Docs</h1>

<h2>Quickstart</h2>
<p>On Linux (glibc 2.35 or newer; on x86-64, a CPU with AVX2), download the program and query a sample file. For a Mac or Windows, see the <a href="/#download">downloads</a>.</p>
${QUICKSTART}
<p>The answer is printed as JSON, and the time taken goes to stderr. To query your own file, pass its path and call the table <code>hits</code>, or name it yourself:</p>
<ul>
<li><code>--table NAME</code> sets the table's name.</li>
<li><code>--memory BYTES</code> sets the memory budget. The default leaves some of the machine's memory free.</li>
<li><code>--threads N</code> sets the number of threads. The default is one per core.</li>
</ul>
<p>To build from source instead, with <a href="https://rustup.rs">Rust</a> installed:</p>
${snippet(`git clone ${GITHUB}.git
cd wcol/rust
cargo build --release --locked -p wcol --features native --bin native_run
target/release/native_run ../data/hits_subset_500k.parquet "SELECT COUNT(*) FROM hits"`)}

<h2>Supported SQL</h2>
<div class="scroll"><table>
<thead><tr><th></th><th>Supported</th><th>Not supported</th></tr></thead>
<tbody>
<tr><td>Queries</td><td><code>SELECT</code> from one table, <code>WHERE</code>, <code>GROUP BY</code>, <code>HAVING</code>, <code>ORDER BY</code>, <code>LIMIT</code>, <code>OFFSET</code>, <code>WITH</code>, queries in <code>FROM</code>, <code>IN (SELECT …)</code>, single-value subqueries</td><td><code>UNION</code>, <code>WITH RECURSIVE</code>, most correlated subqueries</td></tr>
<tr><td>Joins</td><td><code>JOIN</code>, <code>INTERSECT</code>, <code>EXCEPT</code> and <code>EXISTS</code>: only some forms, when they reduce to one grouped read of the table</td><td>General joins, joins between two files</td></tr>
<tr><td>Aggregates</td><td><code>COUNT</code>, <code>COUNT(DISTINCT x)</code>, <code>APPROX_COUNT_DISTINCT</code>, <code>SUM</code>, <code>AVG</code>, <code>MIN</code>, <code>MAX</code></td><td><code>FILTER</code>, median, percentiles</td></tr>
<tr><td>Expressions</td><td>Arithmetic, comparisons, <code>BETWEEN</code>, <code>LIKE</code>, <code>CASE WHEN</code>, <code>COALESCE</code>, <code>NULLIF</code>, <code>ROUND</code>, <code>EXTRACT</code>, <code>DATE_TRUNC</code>, common text functions, regular expressions</td><td><code>CASE x WHEN</code>, <code>\\d</code>, <code>\\w</code> and <code>\\s</code> in regular expressions</td></tr>
<tr><td>Window functions</td><td><code>ROW_NUMBER</code>, <code>RANK</code>, <code>DENSE_RANK</code>; <code>COUNT</code>, <code>SUM</code> and <code>AVG</code> with <code>ROWS</code> frames; <code>LAG</code> and <code>LEAD</code> of numbers</td><td><code>MIN</code> and <code>MAX</code>, most <code>RANGE</code> frames, <code>LAG</code> and <code>LEAD</code> of text</td></tr>
</tbody>
</table></div>
<p>Anything else is refused with an error that says what is not supported.</p>

<h2>Supported files</h2>
<ul>
<li><strong>Types:</strong> booleans, integers, floats, text, dates, times, timestamps, UUIDs, and decimals of up to 18 digits. Columns cannot be nested.</li>
<li><strong>Compression:</strong> none or Snappy everywhere, and ZSTD in the native program. GZIP needs a build from source with <code>--features native,gzip</code>.</li>
</ul>

<h2>Reference</h2>
<ul>
<li><a href="${MAIN}/docs/job-api.md">SQL and job API</a>: the full rules for SQL and types, and the HTTP API on Cloudflare</li>
<li><a href="${MAIN}/docs/deploy.md">Deploying to Cloudflare</a></li>
<li><a href="${MAIN}/docs/architecture.md">Architecture</a></li>
<li><a href="${MAIN}/docs/benchmarks.md">Benchmark notes</a>, with older results</li>
</ul>`;
}
