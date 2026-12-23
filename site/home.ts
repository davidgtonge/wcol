/** The home page: what WCOL is good at, each point with its evidence, and the downloads. */

import { GITHUB, LATEST, MAIN, QUICKSTART } from "./pages.ts";
import { type BenchRun, bestScored, type Cell, cellAt, daysOf, type Engine, ENGINES, type Grid, middleStartup, NAME, totalSeconds } from "./results.ts";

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

export function home({ x86, arm }: { readonly x86: BenchRun; readonly arm: BenchRun }, grid: Grid): string {
  const speedup = Math.min(...[x86, arm].map((run) => seconds(run, "duckdbMs") / seconds(run, "wcolMs")));
  const startup = (engine: Engine) => (middleStartup(grid.cells, engine) / 1000).toFixed(2);
  if (bestScored(grid.cells, "wcol", "with startup").length !== grid.cells.length / ENGINES.length) throw new Error("WCOL's cold score is no longer the best at every size: change the text on starting up");
  const smallest = ENGINES.map((engine) => cellAt(grid.cells, engine, 1, 256));
  const queries = smallest[0]!.answers.length;
  const [little, plenty] = [2, 32].map((gib) => ENGINES.map((engine) => cellAt(grid.cells, engine, 6, gib * 1024)));
  const longest = Math.max(...[...little!, ...plenty!].map((cell) => cell.seconds ?? 0));
  return `<h1>Fast SQL on Parquet files, in very little memory</h1>
<p class="lead">WCOL is a query engine written in Rust. The same engine runs on your machine, in your browser and on Cloudflare.</p>
<p class="actions"><a class="primary" href="/playground/">Try it in your browser</a><a href="${GITHUB}">Source on GitHub</a></p>
<p class="downloads" id="download"><span>Download for</span>${DOWNLOADS.map(([file, label]) => `<a href="${LATEST}/${file}">${label}</a>`).join("")}</p>

<ul class="points">
${[
  point(
    "100 million rows in 96 MB of memory",
    "WCOL answered all 43 ClickBench queries on a 14.8 GB file. Linux held the whole process to 96 MB, file cache included, with no swap. What does not fit goes to disk.",
    `${MAIN}/docs/benchmarks.md#in-96-mb-of-memory`,
    "How we measured",
  ),
  point(
    `${speedup.toFixed(1)} times faster than DuckDB on ClickBench`,
    `The 43 queries over 100 million rows took ${totalSeconds(x86, "wcolMs")}. DuckDB took ${totalSeconds(x86, "duckdbMs")} on the same machine.`,
    "/benchmarks/",
    "Every query",
  ),
  point(
    `Starts in ${startup("wcol")} seconds`,
    `DuckDB takes ${startup("duckdb")}&nbsp;s and ClickHouse ${startup("clickhouse")}&nbsp;s. By ClickBench's cold score, which counts starting up, WCOL came first at every size we tested.`,
    "/benchmarks/#startup",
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
  point("A 2 MB download", "One small open source program for Linux, Mac and Windows, about 4 MB unpacked, with no server to run.", "/docs/", "Docs"),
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
${QUICKSTART}
<p class="small">On a Mac, use <code>wcol-macos-aarch64</code> in place of <code>wcol-linux-$(uname -m)</code>. If macOS blocks a copy you downloaded with a browser, run <code>xattr -d com.apple.quarantine wcol</code> in its folder.</p>
<p class="small">Releases after v0.1.3 carry a signed record of how they were built: <a href="${MAIN}/SECURITY.md#verify-a-download">verify a download</a>.</p>

<h2>When WCOL fits</h2>
<ul>
<li>Your Parquet files are in Cloudflare's R2, and you do not want to keep a server running.</li>
<li>The machine is small, or other programs need its memory.</li>
<li>You want to query a file in the browser, and the file must stay on the computer.</li>
</ul>

<h2>When it does not</h2>
<ul>
<li>You need to join two files. Each query reads one table, and SQL that WCOL cannot run is refused with an error. <a href="/docs/#features">What is supported</a></li>
<li>You need a database to write to. WCOL does not change the files it reads.</li>
<li>You have plenty of memory and want the most speed. ClickHouse is faster then.</li>
</ul>
<p class="small">WCOL is young. All times here are from our own runs, not ClickBench's published results.</p>`;
}
