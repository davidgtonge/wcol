/** The Docs pages, whose text is in docs/: their links and contents, on the site and on GitHub. */

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { test } from "node:test";
import { ROOT } from "../scripts/harness.ts";
import { DOCS, docsPages } from "../site/docs.ts";
import { home } from "../site/home.ts";
import { latestRun, readAgainstAthena, readGrid, readPublished } from "../site/results.ts";

const pages = docsPages();
const all = (html: string, pattern: RegExp) => [...html.matchAll(pattern)].map((match) => match[1]!);
const idsOf = (html: string) => all(html, /\bid="([^"]+)"/g);

test("the contents name every page, and the headings of the page they are on", () => {
  for (const { route, body } of pages) {
    const contents = body.slice(body.indexOf('<nav id="contents"'), body.indexOf("</nav>"));
    const links = all(contents, /href="([^"]+)"/g);
    assert.deepEqual(links.filter((href) => href.startsWith("/")), pages.map((page) => page.route));
    assert.deepEqual(links.filter((href) => href.startsWith("#")), all(body, /<section>\s*(?:<h2|<p><a) id="([^"]+)"/g).map((id) => `#${id}`), route);
  }
});

test("links to the Docs pages lead to a page and a heading", () => {
  const results = path.join(ROOT, "docs/results");
  const ids = new Map(pages.map(({ route, body }) => [route, idsOf(body)]));
  const elsewhere = { route: "/", body: home(latestRun(results), readGrid(path.join(results, "scaling-grid.csv")), readPublished(path.join(results, "clickbench-published.csv")), readAgainstAthena(path.join(results, "cloudflare-vs-athena-efed947.csv")), 0) };
  for (const { route, body } of [...pages, elsewhere]) {
    for (const href of all(body, /href="((?:\/docs\/|#)[^"]*)"/g).filter((link) => !link.endsWith(".css"))) {
      const [to, id] = href.split("#") as [string, string?];
      const found = ids.get(to || route);
      assert.ok(found && (!id || found.includes(id)), `${route} links to ${href}`);
    }
  }
});

test("links from the files lead to files", () => {
  for (const name of ["../README.md", ...fs.readdirSync(DOCS).filter((file) => file.endsWith(".md") && pages.some(({ route }) => route === `/docs/${path.basename(file, ".md")}/`))]) {
    for (const href of all(fs.readFileSync(path.join(DOCS, name), "utf8"), /\]\(([^):#]+)(?:#[^)]*)?\)/g)) {
      assert.ok(fs.existsSync(path.join(DOCS, path.dirname(name), href)), `docs/${name} links to ${href}`);
    }
  }
});

test("the job API's page keeps the anchors that it had when it held all of the reference", () => {
  const ids = idsOf(pages.find(({ route }) => route === "/docs/job-api/")!.body);
  const before = "job-api routes request tuning queries from-and-joins set-operations-with-and-nested-queries subqueries window-functions aggregates-order-by-and-limit expressions differences-from-duckdb column-types outputs json parquet create-model attempts-and-output-keys errors";
  for (const id of before.split(" ")) assert.ok(ids.includes(id), id);
  assert.equal(new Set(ids).size, ids.length);
});
