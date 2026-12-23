/** The Docs pages' examples print what the pages show: on the native command, and on both Workers on Miniflare. */

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { answered, DOCS, type Host, missing, openHost, table } from "../scripts/docs-examples.ts";

const PAGES = fs.readdirSync(DOCS).filter((name) => name.endsWith(".md"));
const read = (name: string) => fs.readFileSync(path.join(DOCS, name), "utf8");

it("an example is a block with its answer right under it", async () => {
  const markdown = "```sh\ncd wcol\n```\n\n```sql\nSELECT 1\n```\n\n| a |\n\nText.\n\n```js\nf()\n```\n\n```json\n{}\n```\n";
  const ran: string[] = [];
  const answer = await answered(markdown, async (language, code, format) => {
    ran.push(`${language}: ${code.trim()}, ${format}`);
    return "answer\n";
  });
  assert.deepEqual(ran, ["sql: SELECT 1, text", "js: f(), json"]);
  assert.equal(answer, markdown.replace("| a |", "answer").replace("```json\n{}\n```", "answer"));
});

it("an answer as a table has its numbers to the right", () => {
  const json = JSON.stringify({ columns: ["name", "n"], rows: [["a|b", "9007199254740993"], [null, 1.5]] });
  assert.equal(table(json), "| name | n |\n| --- | ---: |\n| a\\|b | 9007199254740993 |\n| NULL | 1.5 |\n");
});

describe("on this machine", { skip: missing() }, () => {
  let host: Host;
  before(async () => {
    host = await openHost();
  });
  after(() => host.close());

  for (const name of PAGES.filter((page) => /^```(sql|sh|js)$/m.test(read(page)))) {
    it(`docs/${name}`, async () => {
      const markdown = read(name);
      assert.equal(await answered(markdown, host.run), markdown, "to write the answers anew, see scripts/docs-examples.ts");
    });
  }

  it("what the Queries page says to write runs, and what it replaces is refused", async () => {
    const [, rows = ""] = /^\| Refused \| Runs \|\n.*\n((?:\|.*\n)+)/m.exec(read("queries.md")) ?? [];
    const pairs = [...rows.matchAll(/^\| `(.+?)`.* \| `(.+)` \|$/gm)];
    assert.equal(pairs.length, rows.trimEnd().split("\n").length);
    const runs = async (sql: string) => (await host.query(`SELECT ${sql}${sql.includes(" FROM ") ? "" : " FROM hits"} LIMIT 1`)).ok;
    for (const [, refused, written] of pairs) {
      assert.equal(await runs(refused!), false, refused);
      assert.equal(await runs(written!), true, written);
    }
  });
});
