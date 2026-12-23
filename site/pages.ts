/** The site's pages, but for the home page (home.ts) and Benchmarks (benchmarks.ts). */

import { shellHtml } from "../src/browser/highlight.ts";

export const GITHUB = "https://github.com/davidgtonge/wcol";
export const MAIN = `${GITHUB}/blob/main`;
export const LATEST = `${GITHUB}/releases/latest/download`;
/** The latest release, for the footer. */
const RELEASE = "v0.1.3";

const NAV = [
  ["/", "WCOL"],
  ["/playground/", "Playground"],
  ["/how-it-works/", "How it works"],
  ["/benchmarks/", "Benchmarks"],
  ["/docs/", "Docs"],
] as const;

type Route = (typeof NAV)[number][0];

function nav(current: Route): string {
  const links = NAV.map(([href, label]) => `<a href="${href}"${href === current ? ' aria-current="page"' : ""}>${label}</a>`);
  return `<nav class="site-nav" aria-label="Site">${links.join("")}<theme-toggle></theme-toggle></nav>`;
}

const FOOTER = `<footer class="site-footer"><a href="${GITHUB}">GitHub</a><a href="${MAIN}/LICENSE">MIT licence</a><a href="${GITHUB}/releases/tag/${RELEASE}">${RELEASE}</a><a href="${MAIN}/ROADMAP.md">Roadmap</a><span>Dave Tonge</span></footer>`;

/** What the links and their toggle need. The script comes before anything is drawn. */
const NAV_HEAD = `<script src="/theme.js"></script>
<link rel="stylesheet" href="/nav.css">`;

export function page(route: Route, title: string, body: string): string {
  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${route === "/" ? title : `${title} · WCOL`}</title>
<meta name="description" content="A SQL engine for Parquet files, written in Rust. It runs natively, in the browser and on Cloudflare.">
<link rel="icon" href="data:,">
${NAV_HEAD}
<link rel="stylesheet" href="/playground/theme.css">
<link rel="stylesheet" href="/site.css">
<script type="module" src="/copy.js"></script>
</head>
<body>
${nav(route)}
<main${route === "/" ? ' class="home"' : ""}>
${body}
</main>
${FOOTER}
</body>
</html>
`;
}

/** The browser demo's own page, between the site's links and its footer. */
export function playground(app: string): string {
  return app
    .replace("</head>", `${NAV_HEAD}\n</head>`)
    .replace("<body>", `<body>\n${nav("/playground/")}`)
    .replace("</body>", `${FOOTER}\n</body>`)
    .replace(/<title>.*<\/title>/, "<title>Playground · WCOL</title>");
}

export const snippet = (commands: string) => `<div class="snippet"><pre><code>${shellHtml(commands)}</code></pre></div>`;

export const QUICKSTART = snippet(`curl -L ${LATEST}/wcol-linux-$(uname -m).tar.gz |
  tar xz
curl -LO ${GITHUB}/raw/main/data/hits_subset_500k.parquet
wcol-linux-$(uname -m)/native_run hits_subset_500k.parquet \\
  "SELECT RegionID, COUNT(*) AS n FROM hits GROUP BY RegionID ORDER BY n DESC LIMIT 5"`);

/** `diagram` is query.svg, part of the page so that it takes the page's colours. */
export function howItWorks(diagram: string): string {
  return `<h1>How it works</h1>
<p>WCOL turns a query into small tasks that pass data to one another. A large <code>GROUP BY</code> looks like this:</p>
<figure>${diagram}</figure>

<h2>Four ideas</h2>
<ul>
<li><strong>The same kernels on every host.</strong> The tasks, and the kernels that do their computing, are the same Rust code on your machine, in the browser and on Cloudflare.</li>
<li><strong>One memory budget.</strong> On your machine, all the tasks of a query draw their memory from it.</li>
<li><strong>Partitioned streams.</strong> A hash of the group key decides which reducer a group goes to, so reducers never talk to each other.</li>
<li><strong>Fused column operations.</strong> A scan checks simple filters while it decodes a column, and lends the decoded columns to its combiner instead of copying them.</li>
</ul>

<h2>Planner</h2>
<p>The planner reads the file's footer, which holds the schema and statistics for each row group (a slice of the table's rows). From these it works out which columns to read, which row groups cannot match the <code>WHERE</code> clause, and how many tasks to run. The footer alone can answer a plain <code>COUNT(*)</code>.</p>

<h2>Scans</h2>
<p>Scans read the row groups in parallel. When a scan finishes one, it takes the next, so one slow scan does not hold up the rest. Each scan decodes the columns the query needs, filters them, and starts grouping at once, in its combiner. It then passes on partial totals instead of rows. Repeated text stays as short dictionary numbers for as long as possible, which is cheaper to compare than the text.</p>

<h2>Reducers and finaliser</h2>
<p>All the partial totals of one group meet in the same reducer, which merges them. The finaliser then sorts, limits and formats the answer. If the planner expects few groups, it leaves the reducers out, and the finaliser merges everything.</p>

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
<tr><td>Queries</td><td><code>SELECT</code> from one table, <code>WHERE</code>, <code>GROUP BY</code>, <code>HAVING</code>, <code>ORDER BY</code>, <code>LIMIT</code>, <code>OFFSET</code>, <code>WITH</code>, queries in <code>FROM</code>, <code>UNION</code>, <code>INTERSECT</code>, <code>EXCEPT</code>, <code>IN (SELECT …)</code>, <code>EXISTS</code>, single-value subqueries</td><td><code>WITH RECURSIVE</code>, <code>ROLLUP</code>, <code>ANY</code> and <code>ALL</code></td></tr>
<tr><td>Joins</td><td><code>INNER</code>, <code>LEFT</code>, <code>RIGHT</code>, <code>FULL</code>, <code>SEMI</code> and <code>ANTI JOIN</code> of the table with itself, or of queries that read it. In the browser and on Cloudflare, only some forms.</td><td>Joins between two files, joins without an equality</td></tr>
<tr><td>Aggregates</td><td><code>COUNT</code>, <code>COUNT(DISTINCT x)</code>, <code>APPROX_COUNT_DISTINCT</code>, <code>SUM</code>, <code>AVG</code>, <code>MIN</code>, <code>MAX</code></td><td><code>FILTER</code>, median, percentiles</td></tr>
<tr><td>Expressions</td><td>Arithmetic, comparisons, <code>BETWEEN</code>, <code>LIKE</code>, <code>CASE WHEN</code>, <code>COALESCE</code>, <code>NULLIF</code>, <code>ROUND</code>, <code>EXTRACT</code>, <code>DATE_TRUNC</code>, common text functions, regular expressions</td><td><code>CASE x WHEN</code>, <code>\\d</code>, <code>\\w</code> and <code>\\s</code> in regular expressions</td></tr>
<tr><td>Window functions</td><td><code>ROW_NUMBER</code>, <code>RANK</code>, <code>DENSE_RANK</code>; <code>COUNT</code>, <code>SUM</code>, <code>AVG</code>, <code>MIN</code>, <code>MAX</code>, <code>FIRST_VALUE</code> and <code>LAST_VALUE</code> with <code>ROWS</code> frames; <code>LAG</code> and <code>LEAD</code> with an offset and a default</td><td>Most <code>RANGE</code> frames; <code>MIN</code>, <code>MAX</code>, <code>FIRST_VALUE</code>, <code>LAST_VALUE</code>, <code>LAG</code> and <code>LEAD</code> of text</td></tr>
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
