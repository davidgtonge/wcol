/**
 * Builds the project's site into site/dist (site/README.md).
 *
 *   npm run build:wasm && npm run build:browser && npm run build:site [-- --base=/wcol/]
 */

import fs from "node:fs";
import path from "node:path";
import { latestRun } from "./bench.ts";
import { home } from "./home.ts";
import { benchmarks, docs, howItWorks, page, playground } from "./pages.ts";
import { readGrid, scaling } from "./scaling.ts";

const SITE = import.meta.dirname;
const ROOT = path.dirname(SITE);
const DIST = path.join(SITE, "dist");
const APP = path.join(ROOT, "dist/browser");
const SAMPLE = "data/hits_subset_500k.parquet";
/** The path the site is served under: `/` at wcol.dev, `/<repository>/` on a fork without a domain. */
const BASE = process.argv.find((arg) => arg.startsWith("--base="))?.slice("--base=".length) ?? "/";
/** Pages this site replaced, whose addresses were public. */
const MOVED = ["01-sql-to-graph", "02-exchanges", "03-parquet", "04-streaming", "05-one-graph-two-hosts", "v2-data-flow"];

function write(file: string, html: string): void {
  const to = path.join(DIST, file);
  fs.mkdirSync(path.dirname(to), { recursive: true });
  // Pages link from the site's root; the host's path goes in front here, once.
  fs.writeFileSync(to, html.replace(/\b(href|src)="\/(?!\/)/g, `$1="${BASE}`));
}

if (!fs.existsSync(APP)) throw new Error("no dist/browser: run npm run build:wasm && npm run build:browser first");
fs.rmSync(DIST, { recursive: true, force: true });

const run = latestRun(path.join(ROOT, "docs/results"));
const grid = readGrid(path.join(ROOT, "docs/results/scaling-grid.csv"));
write("index.html", page("/", "WCOL: SQL for Parquet files", home(run, grid)));
write("how-it-works/index.html", page("/how-it-works/", "How it works", howItWorks(fs.readFileSync(path.join(SITE, "query.svg"), "utf8"))));
write("benchmarks/index.html", page("/benchmarks/", "Benchmarks", benchmarks(run)));
write("scaling/index.html", page("/scaling/", "Scaling", scaling(grid)));
write("docs/index.html", page("/docs/", "Docs", docs()));

fs.cpSync(APP, path.join(DIST, "playground"), { recursive: true });
write("playground/index.html", playground(fs.readFileSync(path.join(APP, "index.html"), "utf8")));
fs.cpSync(path.join(ROOT, SAMPLE), path.join(DIST, "playground", SAMPLE));

for (const file of ["site.css", "nav.css", "scaling.css", "theme.js", "copy.js"]) fs.copyFileSync(path.join(SITE, file), path.join(DIST, file));
for (const name of MOVED) {
  write(
    `${name}.html`,
    `<!DOCTYPE html>\n<meta charset="utf-8">\n<meta name="color-scheme" content="light dark">\n<title>Moved</title>\n<meta http-equiv="refresh" content="0; url=how-it-works/">\n<a href="/how-it-works/">This page has moved.</a>\n`,
  );
}
console.log(`wrote ${DIST}, with CI run ${run.x86.run} at ${run.x86.commit}`);
