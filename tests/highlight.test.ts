import assert from "node:assert/strict";
import test from "node:test";
import { shellHtml, sqlHtml } from "../src/browser/highlight.ts";

const text = (html: string) =>
  html.replace(/<\/?span[^>]*>/g, "").replaceAll("&lt;", "<").replaceAll("&gt;", ">").replaceAll("&amp;", "&");

test("a highlighted snippet still reads, and so copies, as it was written", () => {
  for (const sql of ["SELECT a FROM t WHERE b <> '' AND c < 1.5 -- <b>&amp;", "SELECT 'it''s", "/* open", '"Group" "', ""]) {
    assert.equal(text(sqlHtml(sql)), sql);
  }
  const shell = 'A=1 curl -L https://x/y-$(uname -m).gz |\n  tar xz\nrun-$(uname -m)/bin f \\\n  "SELECT COUNT(*) FROM t WHERE a > 1"';
  assert.equal(text(shellHtml(shell)), shell);
});

test("quoted text and comments hold no keywords, and a shell's quotes hold SQL", () => {
  assert.equal(sqlHtml("select 'from'"), `<span class="hl-keyword">select</span> <span class="hl-string">'from'</span>`);
  assert.equal(sqlHtml('"limit" -- by'), `"limit" <span class="hl-comment">-- by</span>`);
  assert.equal(
    shellHtml('run -n "SELECT COUNT(*)"'),
    `<span class="hl-command">run</span> <span class="hl-option">-n</span> "<span class="hl-keyword">SELECT</span> <span class="hl-call">COUNT</span>(*)"`,
  );
});
