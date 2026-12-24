/** The docs' samples with a Run button: through the browser's own query code, each gives the answer that its page prints. */

import assert from "node:assert/strict";
import { openAsBlob } from "node:fs";
import path from "node:path";
import { describe, test } from "node:test";
import { errorText } from "../src/browser/answer.ts";
import { browserProfile } from "../src/browser/profile.ts";
import { runBrowserQuery } from "../src/browser/query.ts";
import { blobSource, footerCache } from "../src/browser/source.ts";
import { instantiateCoordinatorWasm } from "../src/runtime/host/wasm-node.ts";
import { openNodeSpillFile } from "./helpers/spill-file.ts";
import { ROOT } from "../scripts/harness.ts";
import { docsPages } from "../site/docs.ts";
import { queryIn } from "../site/samples.ts";

type Rows = readonly (readonly string[])[];
type Printed = { readonly rows: Rows } | { readonly error: string };

const ENTITIES: Readonly<Record<string, string>> = { "&lt;": "<", "&gt;": ">", "&quot;": '"', "&#39;": "'", "&amp;": "&" };
/** What a reader sees of `html`, and so what the page's script reads: the text between its tags. */
const textOf = (html: string) => (html.match(/[^<>]+(?=<|$)/g) ?? []).join("").replace(/&(?:lt|gt|quot|amp|#39);/g, (entity) => ENTITIES[entity]!);

const asText = (rows: readonly (readonly unknown[])[]): Rows => rows.map((row) => row.map((value) => String(value ?? "NULL")));

/** The names of an answer's columns, then its rows; or its error. */
function readPrinted(html: string): Printed {
  if (html.includes("<table>")) {
    return { rows: [...html.matchAll(/<tr>([^]*?)<\/tr>/g)].map(([, row]) => [...row!.matchAll(/<t[hd][^>]*>([^]*?)<\/t[hd]>/g)].map(([, cell]) => textOf(cell!))) };
  }
  const text = textOf(html);
  if (text.startsWith("{")) {
    const { columns, rows, error } = JSON.parse(text) as { columns: string[]; rows: unknown[][]; error?: string };
    return error === undefined ? { rows: asText([columns, ...rows]) } : { error: errorText(error) };
  }
  // CSV, as `jq` prints it, or the command's error.
  return text.startsWith('"') ? { rows: asText(text.trim().split("\n").map((line) => JSON.parse(`[${line}]`) as unknown[])) } : { error: text.trim() };
}

const samples = docsPages().flatMap(({ route, body }) =>
  body
    .split('<div class="snippet">')
    .slice(1)
    .map((html) => {
      const [, options, sql] = /<code class="sql" data-options='([^']*)'>([^]*?)<\/code>/.exec(html) ?? [];
      const code = textOf(/<pre>([^]*?)<\/pre>/.exec(html)![1]!);
      const [, printed = ""] = /<div class="answer">([^]*?)<\/div><p class="note"/.exec(html) ?? [];
      return { route, code, query: sql === undefined ? undefined : { sql: textOf(sql), options: JSON.parse(options!) as { table?: string; memoryBytes?: number } }, printed };
    }),
);

describe("a sample that runs in the page gives the answer that the page prints", async () => {
  const source = blobSource(await openAsBlob(path.join(ROOT, "data/hits_subset_500k.parquet")));
  const run = async (sql: string, { table = "hits", memoryBytes }: { table?: string; memoryBytes?: number }): Promise<Printed> => {
    try {
      const { text } = await runBrowserQuery(instantiateCoordinatorWasm, browserProfile({ memoryBytes }), { sql, table, location: { kind: "file", name: "hits.parquet" } }, source, footerCache(0), () => new Promise((done) => setImmediate(done)), openNodeSpillFile);
      const { columns, rows } = JSON.parse(text) as { columns: string[]; rows: unknown[][] };
      return { rows: asText([columns, ...rows]) };
    } catch (error) {
      return { error: errorText(error) };
    }
  };
  for (const { route, query, printed } of samples) {
    if (query) test(`${route} ${query.sql.replace(/\s+/g, " ").trim().slice(0, 60)}`, async () => assert.deepEqual(await run(query.sql, query.options), readPrinted(printed)));
  }
});

test("a sample with a query and no Run button does what the browser cannot", () => {
  const CANNOT = [
    /curl -L|curl\.exe|npx /, // fetches the program
    /--source|\.csv|wcol https:/, // reads other files
    /--types/, // reads numbers as dates
    /--output|"format": "parquet"/, // writes files
    /"keys": '"\$KEYS"'/, // reads what another job wrote
    /CREATE MODEL/,
    /process\.env|<!DOCTYPE html>|import wcol|wcol\.query|db\.query/, // a program, or a page, of the reader's own
  ];
  const left = samples.filter(({ code, query }) => !query && /\bSELECT\b/.test(code));
  for (const { route, code } of left) assert.ok(CANNOT.some((reason) => reason.test(code)), `${route} has a query with no Run button, and no reason why:\n${code}`);
  assert.ok(samples.some(({ query }) => query) && left.length > 0);
});

test("a query is taken from a sample as a shell or the Cloudflare API reads it", () => {
  const FILE = "hits_subset_500k.parquet";
  const command = (rest: string) => queryIn(`wcol ${FILE} ${rest}`, "sh");
  assert.deepEqual(command(`\\\n  "SELECT 'a'\n   FROM t" \\\n  --table t --memory 100 --threads 2 |\n  jq -r '.rows'`), { sql: "SELECT 'a'\n   FROM t", options: { table: "t", memoryBytes: 100 } });
  for (const other of [`"SELECT 1" --output a.parquet`, `"SELECT 1" --types a=DATE`, `"SELECT $A"`, `"SELECT \\"a\\""`, `"SELECT 1" > a.json`, `"SELECT 1"\nwcol b.parquet "SELECT 2"`]) assert.equal(command(other), undefined, other);
  assert.equal(queryIn(`wcol other.parquet "SELECT 1"`, "sh"), undefined);

  const request = (body: object) => queryIn(`curl -s "$WCOL_URL/jobs" -H "Authorization: Bearer $WCOL_API_TOKEN" -d '${JSON.stringify(body)}' | jq .`, "sh");
  const hits = { bucket: "output", key: "hits.parquet" };
  const json = { format: "json" };
  assert.deepEqual(request({ sources: { t: hits }, sql: "SELECT 1", output: json }), { sql: "SELECT 1", options: { table: "t" } });
  assert.equal(request({ sources: { t: hits }, sql: "SELECT 1", output: { format: "parquet" } }), undefined);
  assert.equal(request({ sources: { t: { ...hits, types: { a: "DATE" } } }, sql: "SELECT 1", output: json }), undefined);
  assert.equal(request({ sources: { t: hits, u: hits }, sql: "SELECT 1", output: json }), undefined);
});
