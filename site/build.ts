/**
 * Builds the project's site into site/dist (site/README.md).
 *
 *   npm run build:coordinator-wasm && npm run build:browser && npm run build:site [-- --base=/wcol/]
 */

import fs from "node:fs";
import path from "node:path";
import { gzipSync } from "node:zlib";
import esbuild from "esbuild";
import { benchmarks } from "./benchmarks.ts";
import { docsPages } from "./docs.ts";
import { home } from "./home.ts";
import { howItWorks, page, playground } from "./pages.ts";
import { latestRun, readAgainstAthena, readGrid, readInLittleMemory, readLowMemory, readPublished } from "./results.ts";
import { security } from "./security.ts";
import { walkthroughs } from "./walkthroughs/index.ts";
import { record } from "./walkthroughs/record.ts";

const SITE = import.meta.dirname;
const ROOT = path.dirname(SITE);
const DIST = path.join(SITE, "dist");
const APP = path.join(ROOT, "dist/browser");
const SAMPLE = "data/hits_subset_500k.parquet";
/** The path the site is served under: `/` at wcol.dev, `/<repository>/` on a fork without a domain. */
const BASE = process.argv.find((arg) => arg.startsWith("--base="))?.slice("--base=".length) ?? "/";
/** Files whose addresses were public, and the pages that took their place. */
const MOVED = [
  ["01-sql-to-graph.html", "/how-it-works/plan/"],
  ["02-exchanges.html", "/how-it-works/group-by/"],
  ["03-parquet.html", "/how-it-works/parquet/"],
  ["04-streaming.html", "/how-it-works/hosts/"],
  ["05-one-graph-two-hosts.html", "/how-it-works/hosts/"],
  ["v2-data-flow.html", "/how-it-works/"],
  ["scaling/index.html", "/benchmarks/#one-machine"],
] as const;

function write(file: string, html: string): void {
  const to = path.join(DIST, file);
  fs.mkdirSync(path.dirname(to), { recursive: true });
  // Pages link from the site's root; the host's path goes in front here, once.
  fs.writeFileSync(to, html.replace(/\b(href|src)="\/(?!\/)/g, `$1="${BASE}`));
}

if (!fs.existsSync(APP)) throw new Error("no dist/browser: run npm run build:coordinator-wasm && npm run build:browser first");
fs.rmSync(DIST, { recursive: true, force: true });

const run = latestRun(path.join(ROOT, "docs/results"));
const grid = readGrid(path.join(ROOT, "docs/results/scaling-grid.csv"));
const published = readPublished(path.join(ROOT, "docs/results/clickbench-published.csv"));
const athena = readAgainstAthena(path.join(ROOT, "docs/results/cloudflare-vs-athena-efed947.csv"));
/** What a visitor downloads of the engine: its Wasm, compressed as the site's host sends it. */
const engineBytes = fs
  .readdirSync(APP)
  .filter((file) => file.endsWith(".wasm"))
  .reduce((sum, file) => sum + gzipSync(fs.readFileSync(path.join(APP, file))).length, 0);
write("index.html", page("/", "WCOL: SQL on Parquet, CSV and Iceberg", home(run, grid, published, athena, engineBytes)));
write("how-it-works/index.html", page("/how-it-works/", "How it works", howItWorks(fs.readFileSync(path.join(SITE, "query.svg"), "utf8"))));
for (const { route, title, body } of walkthroughs(await record(fs.readFileSync(path.join(ROOT, SAMPLE))))) write(`${route.slice(1)}index.html`, page("/how-it-works/", title, body));
write("benchmarks/index.html", page("/benchmarks/", "Benchmarks", benchmarks(run, grid, published, readLowMemory(path.join(ROOT, "docs/results/low-memory-5a0c1e4.csv")), readInLittleMemory(path.join(ROOT, "docs/results/engines-in-96mb.csv")), athena)));
for (const { route, title, body } of docsPages()) write(`${route.slice(1)}index.html`, page("/docs/", title, body));
write("security/index.html", page("/security/", "Security", security()));

fs.cpSync(APP, path.join(DIST, "playground"), { recursive: true });
write("playground/index.html", playground(fs.readFileSync(path.join(APP, "index.html"), "utf8")));
fs.cpSync(path.join(ROOT, SAMPLE), path.join(DIST, "playground", SAMPLE));

for (const file of ["site.css", "nav.css", "contents.css", "benchmarks.css", "docs.css", "walkthroughs.css", "walkthroughs.js", "theme.js", "copy.js", "contents.js", "preview.png"]) fs.copyFileSync(path.join(SITE, file), path.join(DIST, file));
await esbuild.build({ entryPoints: [path.join(SITE, "run.ts")], outdir: DIST, bundle: true, format: "esm", target: "es2022", minify: true, logLevel: "warning" });
for (const [file, to] of MOVED) {
  write(
    file,
    `<!DOCTYPE html>
<meta charset="utf-8">
<meta name="color-scheme" content="light dark">
<title>Moved</title>
<noscript><meta http-equiv="refresh" content="0; url=${BASE}${to.slice(1)}"></noscript>
<a href="${to}">This page has moved.</a>
<script>
// A link to a section of the old page goes to that section.
const link = document.querySelector("a");
link.hash = location.hash || link.hash;
location.replace(link.href);
</script>
`,
  );
}
console.log(`wrote ${DIST}, with CI run ${run.x86.run} at ${run.x86.commit}`);
