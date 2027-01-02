/** What every page shares, and the How it works page. */

import { shellHtml } from "../src/browser/highlight.ts";
import { walkthroughList } from "./walkthroughs/index.ts";

export const GITHUB = "https://github.com/davidgtonge/wcol";
export const MAIN = `${GITHUB}/blob/main`;
export const LATEST = `${GITHUB}/releases/latest/download`;
/** The latest release, for the footer and the features. */
export const RELEASE = "v0.4.0";

const NAV = [
  ["/", "WCOL"],
  ["/playground/", "Playground"],
  ["/how-it-works/", "How it works"],
  ["/benchmarks/", "Benchmarks"],
  ["/docs/", "Docs"],
  ["/security/", "Security"],
] as const;

type Route = (typeof NAV)[number][0];

function nav(current: Route): string {
  const links = NAV.map(([href, label]) => `<a href="${href}"${href === current ? ' aria-current="page"' : ""}>${label}</a>`);
  return `<nav class="site-nav" aria-label="Site">${links.join("")}<theme-toggle></theme-toggle></nav>`;
}

const FOOTER = `<footer class="site-footer"><a href="${GITHUB}">GitHub</a><a href="${MAIN}/LICENSE">MIT licence</a><a href="${GITHUB}/releases/tag/${RELEASE}">${RELEASE}</a><a href="/docs/changelog/">Changelog</a><a href="${MAIN}/ROADMAP.md">Roadmap</a><span>Dave Tonge</span></footer>`;

/** What the links and their toggle need. The script comes before anything is drawn. */
const NAV_HEAD = `<script src="/theme.js"></script>
<link rel="stylesheet" href="/nav.css">`;

const DESCRIPTION = "A SQL engine for Parquet, CSV and Iceberg, written in Rust. It runs natively, in the browser and on Cloudflare.";

/** What a page says of itself to search engines, and to LinkedIn and others where its link is shared. They take the picture (preview.html) by its full address alone. */
const about = (title: string) => `<title>${title}</title>
<meta name="description" content="${DESCRIPTION}">
<meta property="og:type" content="website">
<meta property="og:site_name" content="WCOL">
<meta property="og:title" content="${title}">
<meta property="og:description" content="${DESCRIPTION}">
<meta property="og:image" content="https://wcol.dev/preview.png">
<meta property="og:image:width" content="1200">
<meta property="og:image:height" content="627">
<meta property="og:image:alt" content="ClickBench queries finished, of 43, in 256 MiB of memory: WCOL 43, DuckDB 24, ClickHouse 3.">
<meta name="twitter:card" content="summary_large_image">`;

export function page(route: Route, title: string, body: string): string {
  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
${about(route === "/" ? title : `${title} · WCOL`)}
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
    .replace(/<title>.*<\/title>/, about("Playground · WCOL"));
}

/** Code, as HTML, in a box. A bar over it says what it is or where it runs, and has a button to copy it (copy.js). `under` is what the box holds below. */
export const codeBox = (label: string, code: string, under = "") =>
  `<div class="snippet"><div class="bar"><span>${label}</span></div><pre><code>${code}</code></pre>${under}</div>`;

/** Shell commands to copy. */
export const snippet = (commands: string) => codeBox("Terminal", shellHtml(commands));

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
<li><strong>Native:</strong> on threads, reading files on the machine, in S3 or at URLs, and spilling to local disk.</li>
<li><strong>Browser:</strong> as WebAssembly in background workers, one for each of up to four threads, reading a local file or a URL, and spilling to the browser’s private storage.</li>
<li><strong>Cloudflare:</strong> as WebAssembly in Durable Objects, which are small servers started on demand. They read files from R2 and stream to one another. Large groupings can go to containers.</li>
</ul>

<h2>Step by step</h2>
<p>Six pages show the parts at work, with real data:</p>
${walkthroughList}
<p>Read more in the <a href="${MAIN}/docs/architecture.md">architecture document</a> and the <a href="${GITHUB}/tree/main/docs/diary">notes on what we tried</a>.</p>`;
}
