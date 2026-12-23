import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { test } from "node:test";
import { benchmarks } from "../site/benchmarks.ts";
import { home } from "../site/home.ts";
import { docs, page, playground } from "../site/pages.ts";
import { latestRun, readGrid } from "../site/results.ts";
import { ROOT } from "../scripts/harness.ts";

const read = (file: string) => fs.readFileSync(path.join(ROOT, file), "utf8");
const THEME = "src/browser/theme.css";
const COLOUR = /#(?:[0-9a-f]{3,4}){1,2}\b|\b(?:rgb|hsl|hwb|lab|lch|oklab|oklch)a?\(/i;

test("every page has the toggle, the script before its body, and the footer", () => {
  for (const html of [page("/docs/", "Docs", "<h1>Docs</h1>"), playground(read("src/browser/index.html"))]) {
    assert.match(html, /<script src="\/theme\.js"><\/script>[^]*<\/head>/);
    assert.match(html, /<link rel="stylesheet" href="[^"]*theme\.css">/);
    assert.match(html, /<nav class="site-nav"[^]*<theme-toggle><\/theme-toggle><\/nav>/);
    assert.match(html, /<footer class="site-footer">[^]*<\/footer>\s*<\/body>/);
  }
});

test("theme.css alone names colours, each for light and for dark", () => {
  assert.doesNotMatch(read(THEME).replace(/light-dark\(#\w+, #\w+\)/g, ""), COLOUR);
  const site = ["site", "site/walkthroughs"].flatMap((folder) => fs.readdirSync(path.join(ROOT, folder)).filter((name) => /\.(css|js|svg|ts)$/.test(name)).map((name) => `${folder}/${name}`));
  for (const file of [...site, "src/browser/index.html", "src/browser/page.ts"]) {
    assert.doesNotMatch(read(file), COLOUR, file);
    if (file !== "site/theme.js") assert.doesNotMatch(read(file), /prefers-color-scheme/, file);
  }
});

test("the home page's links to the Docs page lead to its headings", () => {
  const results = path.join(ROOT, "docs/results");
  const links = [...home(latestRun(results), readGrid(path.join(results, "scaling-grid.csv")), 0).matchAll(/"\/docs\/#([^"]+)"/g)].map((match) => match[1]!);
  assert.ok(links.includes("features"));
  for (const id of links) assert.match(docs(), new RegExp(`<h2 id="${id}"`));
});

test("the contents and the links from elsewhere lead to headings of the Benchmarks page", () => {
  const results = path.join(ROOT, "docs/results");
  const [run, grid] = [latestRun(results), readGrid(path.join(results, "scaling-grid.csv"))];
  const html = benchmarks(run, grid);
  const ids = [...html.matchAll(/<h[23] id="([^"]+)"/g)].map((match) => match[1]!);
  const contents = html.slice(html.indexOf('<nav id="contents"'), html.indexOf("</nav>"));
  assert.deepEqual([...contents.matchAll(/href="#([^"]+)"/g)].map((match) => match[1]), ids);
  assert.equal(new Set(ids).size, ids.length);
  const links = [...`${home(run, grid, 0)}${read("site/build.ts")}`.matchAll(/"\/benchmarks\/#([^"]+)"/g)].map((match) => match[1]!);
  // The Scaling page, now part of this one, had the first two.
  for (const id of ["cores", "startup", ...links]) assert.ok(ids.includes(id), id);
});
