/** The home page: what WCOL is good at, each point with its evidence, and the downloads. */

import { type BenchRun, totalSeconds } from "./bench.ts";
import { GITHUB, LATEST, MAIN, QUICKSTART } from "./pages.ts";
import { bestScored, type Cell, cellAt, daysOf, type Engine, ENGINES, type Grid, middleStartup, NAME } from "./scaling.ts";

const DOWNLOADS = [
  ["wcol-linux-x86_64.tar.gz", "Linux x64"],
  ["wcol-linux-aarch64.tar.gz", "Linux arm64"],
  ["wcol-macos-aarch64.tar.gz", "Mac (Apple silicon)"],
  ["wcol-windows-x86_64.zip", "Windows x64"],
] as const;

const seconds = (run: BenchRun, engine: "wcolMs" | "duckdbMs") => run.rows.reduce((sum, row) => sum + row[engine], 0);

const point = (title: string, text: string, href: string, link: string) =>
  `<li><h2>${title}</h2><p>${text} <a href="${href}">${link}</a></p></li>`;

/** The engines' total times at one size, fastest first, on a scale that ends at `longest` seconds. */
function race(title: string, cells: readonly Cell[], longest: number): string {
  const rows = cells
    .map((cell) => ({ engine: cell.engine, seconds: cell.seconds ?? Number.NaN }))
    .sort((a, b) => a.seconds - b.seconds)
    .map(({ engine, seconds }) => `<dt>${NAME[engine]}</dt><dd><i class="${engine}" style="--share:${(seconds / longest).toFixed(3)}"></i>${seconds.toFixed(0)} s</dd>`);
  return `<div><h3>${title}</h3><dl>${rows.join("")}</dl></div>`;
}

export function home({ x86, arm }: { readonly x86: BenchRun; readonly arm: BenchRun }, grid: Grid): string {
  const speedup = Math.min(...[x86, arm].map((run) => seconds(run, "duckdbMs") / seconds(run, "wcolMs")));
  const small = (engine: Engine) => cellAt(grid.cells, engine, 1, 256).finished;
  const startup = (engine: Engine) => (middleStartup(grid.cells, engine) / 1000).toFixed(2);
  if (bestScored(grid.cells, "wcol", "with startup").length !== grid.cells.length / ENGINES.length) throw new Error("WCOL's cold score is no longer the best at every size: change the text on starting up");
  const [little, plenty] = [2, 32].map((gib) => ENGINES.map((engine) => cellAt(grid.cells, engine, 6, gib * 1024)));
  const longest = Math.max(...[...little!, ...plenty!].map((cell) => cell.seconds ?? 0));
  return `<h1>Fast SQL on Parquet files, in very little memory</h1>
<p class="lead">WCOL is a query engine written in Rust. The same engine runs on your machine, in your browser and on Cloudflare.</p>
<p class="actions" id="download"><span>Download for</span>${DOWNLOADS.map(([file, label]) => `<a class="primary" href="${LATEST}/${file}">${label}</a>`).join("")}</p>
<p class="actions minor"><a href="/playground/">Try it in your browser</a><a href="${GITHUB}">Source on GitHub</a></p>

<ul class="points">
${[
  point(
    "100 million rows in 96 MB of memory",
    `WCOL answered all 43 ClickBench queries on a 14.8 GB file with its memory capped at 96 MB. What does not fit goes to disk. With 256 MiB, DuckDB finished ${small("duckdb")} of them and ClickHouse ${small("clickhouse")}.`,
    `${MAIN}/docs/benchmarks.md#in-96-mb-of-memory`,
    "How we measured",
  ),
  point(
    `${speedup.toFixed(1)} times faster than DuckDB`,
    `ClickBench's 43 queries over 100 million rows took ${totalSeconds(x86, "wcolMs")}. DuckDB took ${totalSeconds(x86, "duckdbMs")} on the same machine.`,
    "/benchmarks/",
    "Every query",
  ),
  point(
    `Starts in ${startup("wcol")} seconds`,
    `DuckDB takes ${startup("duckdb")}&nbsp;s and ClickHouse ${startup("clickhouse")}&nbsp;s. By ClickBench's cold score, which counts starting up, WCOL came first at every size we tested.`,
    "/scaling/#startup",
    "Startup and cold times",
  ),
  point(
    "Runs on Cloudflare",
    "One query spreads over many Durable Objects and reads Parquet straight from R2. Nothing runs between queries. This is the newest part, and still experimental.",
    `${MAIN}/docs/deploy.md`,
    "Deploy it",
  ),
  point(
    "Runs in a browser tab",
    "Open a Parquet file and query it on the page. The engine is 1.3 MB of WebAssembly, and your file stays on your computer.",
    "/playground/",
    "Playground",
  ),
  point("A 2 MB download", "One small program for Linux, Mac and Windows, with no server to run. It is open source, under the MIT licence.", "/docs/", "Docs"),
].join("\n")}
</ul>

<h2>Built for small machines</h2>
<figure class="race">
${race("With 2 GiB of memory", little!, longest)}
${race("With 32 GiB of memory", plenty!, longest)}
<figcaption>Total time for ClickBench's 43 queries over 100 million rows, on 6 cores. Shorter is faster. Measured on ${daysOf(little!)}. With plenty of memory, ClickHouse is the fastest of the three. <a href="/scaling/">See all the scaling charts</a>.</figcaption>
</figure>

<h2>Try it</h2>
<p>On Linux, this fetches WCOL and a 60 MB sample file, and runs a query:</p>
${QUICKSTART}
<p class="small">On a Mac, use <code>wcol-macos-aarch64</code> in place of <code>wcol-linux-$(uname -m)</code>. If macOS blocks a copy you downloaded with a browser, run <code>xattr -d com.apple.quarantine native_run</code> in its folder.</p>
<p class="small">Releases after v0.1.2 carry a signed record of how they were built: <a href="${MAIN}/SECURITY.md#verify-a-download">verify a download</a>.</p>

<h2>Good to know</h2>
<p>WCOL is young. Each query reads one table: general joins are not supported yet, and SQL it cannot run is refused with an error. All times here are from our own runs, not ClickBench's published results.</p>`;
}
