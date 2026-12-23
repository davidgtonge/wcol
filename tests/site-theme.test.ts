import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { test } from "node:test";
import { page, playground } from "../site/pages.ts";
import { ROOT } from "../scripts/harness.ts";

const read = (file: string) => fs.readFileSync(path.join(ROOT, file), "utf8");
const THEME = "src/browser/theme.css";
const COLOUR = /#(?:[0-9a-f]{3,4}){1,2}\b|\b(?:rgb|hsl|hwb|lab|lch|oklab|oklch)a?\(/i;

test("every page has the toggle, and the script before its body", () => {
  for (const html of [page("/docs/", "Docs", "<h1>Docs</h1>"), playground(read("src/browser/index.html"))]) {
    assert.match(html, /<script src="\/theme\.js"><\/script>[^]*<\/head>/);
    assert.match(html, /<link rel="stylesheet" href="[^"]*theme\.css">/);
    assert.match(html, /<nav class="site-nav"[^]*<theme-toggle><\/theme-toggle><\/nav>/);
  }
});

test("theme.css alone names colours, each for light and for dark", () => {
  assert.doesNotMatch(read(THEME).replace(/light-dark\(#\w+, #\w+\)/g, ""), COLOUR);
  const site = fs.readdirSync(path.join(ROOT, "site")).filter((name) => /\.(css|js|svg|ts)$/.test(name)).map((name) => `site/${name}`);
  for (const file of [...site, "src/browser/index.html", "src/browser/page.ts"]) {
    assert.doesNotMatch(read(file), COLOUR, file);
    if (file !== "site/theme.js") assert.doesNotMatch(read(file), /prefers-color-scheme/, file);
  }
});
