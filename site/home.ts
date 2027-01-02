/** The home page: the README's text, shortened, with the evidence for its claims and the downloads. */

import { quickstart } from "./docs.ts";
import { GITHUB, LATEST } from "./pages.ts";
import { type AgainstAthena, athenaTotal, type BenchRun, bestScored, type Cell, cellAt, daysOf, type Engine, ENGINES, type Grid, middleStartup, NAME, type Published, totalSeconds } from "./results.ts";

const DOWNLOADS = [
  ["wcol-linux-x86_64.tar.gz", "Linux x64"],
  ["wcol-linux-aarch64.tar.gz", "Linux arm64"],
  ["wcol-macos-aarch64.tar.gz", "Mac (Apple silicon)"],
  ["wcol-windows-x86_64.zip", "Windows x64"],
] as const;

const seconds = (run: BenchRun, engine: "wcolMs" | "duckdbMs") => run.rows.reduce((sum, row) => sum + row[engine], 0);

const point = (title: string, text: string, href: string, link: string) =>
  `<li><h2>${title}</h2><p>${text} <a href="${href}">${link}</a></p></li>`;

/** A bar for each engine, in the order given, on a scale that ends at `most`. */
function bars(title: string, rows: readonly { readonly engine: Engine; readonly value: number; readonly text: string }[], most: number): string {
  const drawn = rows.map(({ engine, value, text }) => `<dt>${NAME[engine]}</dt><dd><i class="${engine}" style="--share:${(value / most).toFixed(3)}"></i>${text}</dd>`);
  return `<div><h3>${title}</h3><dl>${drawn.join("")}</dl></div>`;
}

/** The engines' total times at one size, fastest first. */
const race = (title: string, cells: readonly Cell[], longest: number) =>
  bars(
    title,
    cells.map((cell) => ({ engine: cell.engine, value: cell.seconds ?? Number.NaN, text: `${cell.seconds?.toFixed(0)} s` })).sort((a, b) => a.value - b.value),
    longest,
  );

export function home({ x86, arm }: { readonly x86: BenchRun; readonly arm: BenchRun }, grid: Grid, published: readonly Published[], athena: AgainstAthena, engineBytes: number): string {
  const speedup = Math.min(...[x86, arm].map((run) => seconds(run, "duckdbMs") / seconds(run, "wcolMs")));
  const startup = (engine: Engine) => (middleStartup(grid.cells, engine) / 1000).toFixed(2);
  if (bestScored(grid.cells, "wcol", "with startup").length !== grid.cells.length / ENGINES.length) throw new Error("WCOL's cold score is no longer the best at every size: change the text on starting up");
  const smallest = ENGINES.map((engine) => cellAt(grid.cells, engine, 1, 256));
  const queries = smallest[0]!.answers.length;
  const [little, plenty] = [2, 32].map((gib) => ENGINES.map((engine) => cellAt(grid.cells, engine, 6, gib * 1024)));
  const longest = Math.max(...[...little!, ...plenty!].map((cell) => cell.seconds ?? 0));
  return `<h1>A high-performance query engine written in safe, readable Rust</h1>
<p class="lead">WCOL runs SQL on Parquet files, CSV and Iceberg tables, in very little memory. The same engine runs on your machine, in your browser and on Cloudflare. <a href="/docs/#features">See what works where</a>.</p>
<p class="actions"><a class="primary" href="/playground/">Try it in your browser</a><a href="${GITHUB}">Source on GitHub</a></p>
<p class="downloads" id="download"><span>Download (4 MB) for</span>${DOWNLOADS.map(([file, label]) => `<a href="${LATEST}/${file}">${label}</a>`).join("")}</p>

<ul class="points">
${[
  point(
    "Very memory efficient",
    "WCOL can execute queries that process gigabytes of data using less than 100 MB of RAM. All 43 ClickBench queries, over 100 million rows in a 14.8 GB file, ran with the whole process held to 96 MB.",
    "/benchmarks/#least-memory",
    "How we measured",
  ),
  point(
    "Fast, especially at low memory",
    `WCOL achieves ${speedup.toFixed(1)}× DuckDB's performance on ClickBench: ${totalSeconds(x86, "wcolMs")} against ${totalSeconds(x86, "duckdbMs")}. In <a href="/benchmarks/#clickbench">ClickBench's published results</a> it is faster than DuckDB on all ${new Set(published.map(({ machine }) => machine)).size} machines. It remains effective under ridiculously low memory, where other engines bail out.`,
    "/benchmarks/",
    "Every query",
  ),
  point(
    "Portable",
    "Runs as a native multi-threaded binary, in the browser with Web Workers, or across a pool of Cloudflare Durable Objects, with the same core execution code on all three.",
    "/how-it-works/hosts/",
    "One engine, three hosts",
  ),
  point(
    `Starts in ${startup("wcol")} seconds`,
    `DuckDB takes ${startup("duckdb")}&nbsp;s and ClickHouse ${startup("clickhouse")}&nbsp;s. By ClickBench's cold score, which counts starting up, WCOL came first at every size we tested.`,
    "/benchmarks/#startup",
    "Startup and cold times",
  ),
  point(
    "Faster than Athena, on Cloudflare",
    `One query spreads over many Durable Objects and reads Parquet straight from R2. ClickBench's 43 queries, one at a time, took ${athenaTotal(athena, "repeat").toFixed(0)}&nbsp;s, against ${athenaTotal(athena, "athenaRepeat").toFixed(0)}&nbsp;s in its published results for Amazon Athena. This is the newest part, and still experimental. <a href="/docs/deploy/">Deploy it</a>, or`,
    "/benchmarks/#athena",
    "see every query",
  ),
  point(
    "Runs in a browser tab",
    `Open a Parquet file and query it on the page. The engine is ${(engineBytes / 1e6).toFixed(1)} MB of WebAssembly, and your file stays on your computer.`,
    "/playground/",
    "Playground",
  ),
].join("\n")}
</ul>

<h2>Built for small machines</h2>
<figure class="race">
${bars("Queries finished with 256 MiB of memory, on 1 core", smallest.map(({ engine, finished }) => ({ engine, value: finished, text: `${finished} of ${queries}` })), queries)}
${race("Total time with 2 GiB, on 6 cores", little!, longest)}
${race("Total time with 32 GiB, on 6 cores", plenty!, longest)}
<figcaption>ClickBench's 43 queries over 100 million rows, measured on ${daysOf([...smallest, ...little!, ...plenty!])}. For the times, shorter is faster. With plenty of memory, ClickHouse is the fastest of the three. <a href="/benchmarks/#one-machine">See all the scaling charts</a>.</figcaption>
</figure>

<h2>Try it</h2>
<p>On Linux, this fetches WCOL and a 60 MB sample file, and runs a query:</p>
${quickstart()}
<p class="small">For a Mac or Windows, or to build it yourself, see <a href="/docs/install/">Install</a>.</p>

<h2>Try out WCOL if</h2>
<ul>
<li>You've ever had memory issues with DuckDB.</li>
<li>You want to squeeze some extra performance out of your existing analytical workloads.</li>
<li>You want to run fully serverless queries over large Parquet datasets or Iceberg tables.</li>
<li>You want to query data in the browser or another JavaScript environment.</li>
<li>You want a query engine you can understand, hack on or include in your Rust project.</li>
<li>You're in the DataFusion ecosystem and are tired of burning CPU cycles compiling.</li>
</ul>

<h2>When it does not fit</h2>
<ul>
<li>You need SQL that WCOL does not run. It is refused with an error. <a href="/docs/#features">What is supported</a></li>
<li>You need a database to write to. WCOL does not change the files it reads.</li>
<li>You have plenty of memory and want the most speed. ClickHouse is faster then.</li>
</ul>

<h2>Why?</h2>
<ul>
<li>Improving performance by just 10% can save a hell of a lot of compute (and trees).</li>
<li>I wanted to prove that a solid architecture with clear, readable code can deliver best-in-class performance.</li>
<li>I don't like long compile times (looking at you, DataFusion).</li>
<li>I like a challenge and have implemented various columnar data stores and query engines over the last few years.</li>
<li>I like Cloudflare's Durable Object primitive and wanted to see if I could build a Trino-like engine on top of it.</li>
</ul>
<p>The result is WCOL. Originally, I was focused on building an efficient WASM columnar store. The scope expanded :-)</p>

<h2>Design and architecture</h2>
<p>As coding agents become better and better at implementing code, I believe architecture becomes more important than ever. WCOL has a clear overarching architecture and some strict design constraints. These have enabled coding agents, with careful supervision, to build a query engine that is faster than DuckDB and runs with less memory.</p>
<ol>
<li><strong>Sans-I/O.</strong> Deterministic computation kernels, with effects such as I/O handled outside the kernels.</li>
<li><strong>Explicit state management.</strong> State is in as few places as possible, with clear ownership and lifecycles.</li>
<li><strong>Strict memory management.</strong> A task can finish its work and ask for more memory; it can't allocate memory itself.</li>
<li><strong>Explicit execution boundaries.</strong> Computation is broken down into tasks that can be scheduled independently of where and how they execute.</li>
</ol>
<p><a href="/how-it-works/">How it works</a> walks through the code and the architecture in more detail.</p>
<p>Find a bug or missing a feature? Please <a href="${GITHUB}/issues">raise an issue</a> (or a PR).</p>
<p class="small">WCOL is young. The times here are from our own runs, except those from ClickBench's published results.</p>`;
}
