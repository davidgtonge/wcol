import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { test } from "node:test";
import { benchmarks } from "../site/benchmarks.ts";
import { docsPages } from "../site/docs.ts";
import { home } from "../site/home.ts";
import { page, playground } from "../site/pages.ts";
import { latestRun, parseCsv, readAgainstAthena, readGrid, readInLittleMemory, readLowMemory, readPublished } from "../site/results.ts";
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

test("the contents and the links from elsewhere lead to headings of the Benchmarks page", () => {
  const results = path.join(ROOT, "docs/results");
  const [run, grid, published] = [latestRun(results), readGrid(path.join(results, "scaling-grid.csv")), readPublished(path.join(results, "clickbench-published.csv"))];
  const athena = readAgainstAthena(path.join(results, "cloudflare-vs-athena-efed947.csv"));
  const html = benchmarks(run, grid, published, readLowMemory(path.join(results, "low-memory-5a0c1e4.csv")), readInLittleMemory(path.join(results, "engines-in-96mb.csv")), athena);
  const ids = [...html.matchAll(/<h[23] id="([^"]+)"/g)].map((match) => match[1]!);
  const contents = html.slice(html.indexOf('<nav id="contents"'), html.indexOf("</nav>"));
  assert.deepEqual([...contents.matchAll(/href="#([^"]+)"/g)].map((match) => match[1]), ids);
  assert.equal(new Set(ids).size, ids.length);
  assert.match(html, /<td>96 MB<\/td><td>588 s<\/td><td>103 s<\/td><td>40\.1 GB<\/td>/);
  assert.match(html, /<td>WCOL<\/td><td>0\.2\.3<\/td><td>43<\/td><\/tr>\n<tr><td>iceblood, a process for each query<\/td><td>0\.5\.0<\/td><td>41<\/td>/);
  assert.match(html, /<td>94 s<\/td><td>111 s<\/td><td>0\.84<\/td>[^]*<td>76 s<\/td><td>98 s<\/td><td>0\.77<\/td>/);
  const links = [...`${home(run, grid, published, athena, 0)}${read("site/build.ts")}`.matchAll(/"\/benchmarks\/#([^"]+)"/g)].map((match) => match[1]!);
  // The Scaling page, now part of this one, had the first two.
  for (const id of ["cores", "startup", ...links]) assert.ok(ids.includes(id), id);
});

test("a shared link shows the picture, whose numbers are the grid's", () => {
  const finished = new Map<string, number>();
  for (const row of parseCsv<"engine" | "cores" | "memory_mib" | "status">(read("docs/results/scaling-grid.csv"))) {
    if (row.cores === "1" && row.memory_mib === "256" && row.status === "ok") finished.set(row.engine, (finished.get(row.engine) ?? 0) + 1);
  }
  const shown = [...read("site/preview.html").matchAll(/<dt[^>]*>(\w+)<\/dt><dd><i style="--finished: (\d+)"><\/i>(\d+)</g)].map(([, engine, bar, number]) => [engine, Number(bar), Number(number)]);
  assert.deepEqual(shown, ["WCOL", "DuckDB", "ClickHouse"].map((engine) => [engine, finished.get(engine.toLowerCase()), finished.get(engine.toLowerCase())]));
  for (const html of [page("/", "WCOL", ""), ...docsPages().map(({ title, body }) => page("/docs/", title, body)), playground(read("src/browser/index.html"))]) {
    const about = new Map([...html.matchAll(/<meta (?:property|name)="([^"]+)" content="([^"]+)">/g)].map(([, name, content]) => [name, content]));
    assert.equal(about.get("og:title"), html.match(/<title>(.*)<\/title>/)?.[1]);
    assert.ok(about.get("og:description"));
    assert.equal(about.get("og:image"), "https://wcol.dev/preview.png");
    assert.ok(about.get("og:image:alt")?.endsWith(`: ${shown.map(([engine, number]) => `${engine} ${number}`).join(", ")}.`));
  }
  const png = fs.readFileSync(path.join(ROOT, "site/preview.png"));
  assert.deepEqual([png.readUInt32BE(16), png.readUInt32BE(20)], [1200, 627]);
});
